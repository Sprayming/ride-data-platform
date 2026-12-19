"""指标服务：读 ADS / 元数据，并提供数据入库接口。

读接口：指标口径、跑批状态、水位、质量明细、血缘。
写接口：
- POST /ingest/upload   Excel 上传 → 真实链路 ODS（dry_run 预检 / staging 原子切换 / 自动备份）
- POST /ingest/landing  JSON 推送 → 合成链路 ODS（按 dt 覆盖）
- GET  /ingest/backups  列出入库备份
- POST /ingest/restore  用备份回滚 ODS 表

Agent：
- POST /agent/chat          自然语言取数/运维问答（只读工具 + trace）
- GET  /agent/quality-brief 质量值班巡检：简报 + 异常归因 + 处置建议

商城（路由在 api/mall.py，前端静态页在 mall/）：
- GET  /api/mall/config|products|freight|orders/{id}
- POST /api/mall/orders|chat

启动：
    uvicorn api.main:app --host 127.0.0.1 --port 8090
文档：
    http://127.0.0.1:8090/docs
"""

from __future__ import annotations

import json
import tempfile
import time
from datetime import date
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from api.mall import router as mall_router
from pipeline import etl_ods, registry
from pipeline.db import connect, now, record_run

ROOT = Path(__file__).resolve().parent.parent

app = FastAPI(title="电商数据中台 · 指标服务", version="1.0.0")

# 看板是静态页（8012），入库表单要跨端口调用本服务（8090）。
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:8012", "http://localhost:8012"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def _startup_check() -> None:
    problems = registry.validate_registry()
    if problems:
        raise RuntimeError("指标注册表校验失败: " + "; ".join(problems))


@app.get("/")
def root() -> dict:
    return {
        "service": "ecom-data-platform metrics api",
        "endpoints": [
            "/health", "/metrics/catalog", "/metrics", "/dq/report", "/lineage",
            "/pipeline/status", "/pipeline/watermark", "/dq/detail",
            "/ingest/upload", "/ingest/landing",
            "/ingest/backups", "/ingest/restore",
            "/agent/chat", "/agent/quality-brief",
        ],
    }


@app.get("/health")
def health() -> dict:
    conn = connect()
    try:
        day_rows = conn.execute("SELECT COUNT(*) FROM ads_city_day").fetchone()[0]
        bill_rows = conn.execute("SELECT COUNT(*) FROM ads_bill_city_day").fetchone()[0]
        funnel_rows = conn.execute("SELECT COUNT(*) FROM ads_order_funnel_day").fetchone()[0]
        coupon_buyer_rows = conn.execute("SELECT COUNT(*) FROM ads_coupon_buyer_day").fetchone()[0]
        mkt_rows = conn.execute("SELECT COUNT(*) FROM ads_marketing_city_day").fetchone()[0]
        rev_rows = conn.execute("SELECT COUNT(*) FROM ads_card_revenue_city_day").fetchone()[0]
        rng = conn.execute("SELECT MIN(dt), MAX(dt) FROM ads_city_day").fetchone()
        bill_rng = conn.execute("SELECT MIN(dt), MAX(dt) FROM ads_bill_city_day").fetchone()
    finally:
        conn.close()
    return {
        "status": "ok",
        "ads_city_day_rows": day_rows,
        "ads_bill_rows": bill_rows,
        "ads_funnel_rows": funnel_rows,
        "ads_coupon_buyer_rows": coupon_buyer_rows,
        "ads_marketing_rows": mkt_rows,
        "ads_card_revenue_rows": rev_rows,
        "date_range": [rng[0], rng[1]],
        "bill_date_range": [bill_rng[0], bill_rng[1]],
    }


@app.get("/metrics/catalog")
def metrics_catalog() -> dict:
    return registry.catalog()


@app.get("/metrics")
def metrics(
    metric: str = Query(..., description="指标 id，如 gmv / cancel_rate"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    group_by: str = Query("day", description="day / month / city / buyer_level / coupon_type"),
) -> dict:
    try:
        return registry.query(metric, start, end, group_by)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/dq/report")
def dq_report(dt: str | None = None) -> dict:
    conn = connect()
    try:
        where = "WHERE dt = ?" if dt else ""
        params = (dt,) if dt else ()
        rows = conn.execute(
            f"""
            SELECT rule_code, severity,
                   SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END) AS failed_days,
                   SUM(metric_value) AS total_value
            FROM meta_dq_result {where}
            GROUP BY rule_code, severity
            ORDER BY CASE severity WHEN 'block' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END,
                     rule_code
            """,
            params,
        ).fetchall()
    finally:
        conn.close()
    return {"dt": dt or "ALL", "rules": [dict(r) for r in rows]}


@app.get("/lineage")
def lineage(table: str | None = None) -> dict:
    conn = connect()
    try:
        if table:
            rows = conn.execute(
                """
                SELECT upstream_table, downstream_table, job_id, transform_desc
                FROM meta_lineage_edge
                WHERE upstream_table = ? OR downstream_table = ?
                ORDER BY edge_id
                """,
                (table, table),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT upstream_table, downstream_table, job_id, transform_desc "
                "FROM meta_lineage_edge ORDER BY edge_id"
            ).fetchall()
    finally:
        conn.close()
    return {"table": table or "ALL", "edges": [dict(r) for r in rows]}


# ===========================================================================
# 数据中台看板接口：跑批状态 / 水位 / 质量明细
# 只读 ADS 与 meta_*，不触发任何加工。
#
# 库里有两条链路，必须分开看，否则「合成数据日期更新」会冒充真实数据：
# - real：pipeline/real 导入运营 Excel，任务 job_id 以 real_ 开头
# - synthetic：datagen 生成的模拟数据，任务 ods_load_fact / *_build_dt
# ===========================================================================

_LAYER_ORDER = ("ODS", "DWD", "DWS", "ADS")

_SYNTHETIC_JOB_IDS = (
    "ods_load_fact",
    "ods_load_dim",
    "dwd_build_dt",
    "dws_build_dt",
    "ads_build_dt",
)

_REAL_DQ_TABLES = (
    "dwd_bill_recon",
    "dwd_capacity_day",
    "dwd_card_revenue",
    "dwd_coupon_day",
    "dwd_coupon_buyer",
    "dwd_driver_assessment",
    "dwd_fin_completion",
    "dwd_hourly",
    "dwd_marketing",
    "dwd_order_funnel",
    "dwd_goods_order",
    "dwd_card_refund",
)

_SYNTHETIC_DQ_TABLES = ("dwd_order_detail", "dws_city_day")

_DATASETS = {
    "real": {
        "title": "真实数据",
        "description": "运营 Excel 导入，2026-01 ~ 2026-10；含商城实物订单与权益卡退款",
    },
    "synthetic": {
        "title": "合成数据",
        "description": "datagen 模拟 + 脏数据注入，2026-09 ~ 2026-11",
    },
}


def _job_scope(dataset: str, alias: str = "j.") -> tuple[str, list]:
    if dataset == "synthetic":
        placeholders = ",".join("?" for _ in _SYNTHETIC_JOB_IDS)
        return f"{alias}job_id IN ({placeholders})", list(_SYNTHETIC_JOB_IDS)
    return f"{alias}job_id LIKE ?", ["real_%"]


def _dq_scope(dataset: str) -> tuple[str, list]:
    tables = _SYNTHETIC_DQ_TABLES if dataset == "synthetic" else _REAL_DQ_TABLES
    placeholders = ",".join("?" for _ in tables)
    return f"table_name IN ({placeholders})", list(tables)


def _dataset_watermark(conn, dataset: str) -> str:
    clause, params = _job_scope(dataset, alias="")
    value = conn.execute(
        f"SELECT MAX(dt) FROM meta_job_run WHERE {clause} AND dt <> 'ALL'",
        tuple(params),
    ).fetchone()[0]
    return value or ""


@app.get("/pipeline/watermark")
def pipeline_watermark() -> dict:
    """两套数据各自的水位；看板用它判断数据新不新。"""

    conn = connect()
    try:
        rows = conn.execute(
            "SELECT source_table, last_dt, updated_at FROM meta_watermark ORDER BY source_table"
        ).fetchall()
        datasets = {
            name: _dataset_watermark(conn, name) for name in _DATASETS
        }
    finally:
        conn.close()
    return {
        "latest_dt": datasets.get("real", ""),
        "datasets": datasets,
        "watermarks": [dict(row) for row in rows],
    }


@app.get("/pipeline/status")
def pipeline_status(dataset: str = Query("real", pattern="^(real|synthetic)$")) -> dict:
    """指定链路每层最近一次跑批状态 + 最新一天的质量红灯数。

    口径：每个 job_id 取 run_id 最大的那条，避免把历史 284 天全铺出来。
    """

    job_clause, job_params = _job_scope(dataset)
    dq_clause, dq_params = _dq_scope(dataset)

    conn = connect()
    try:
        rows = conn.execute(
            f"""
            SELECT j.job_id, j.layer, j.table_name, j.dt, j.run_type, j.status,
                   j.rows_in, j.rows_out, j.duration_ms, j.started_at, j.finished_at
            FROM meta_job_run j
            JOIN (
                SELECT job_id, MAX(run_id) AS max_id
                FROM meta_job_run GROUP BY job_id
            ) latest ON j.run_id = latest.max_id
            WHERE {job_clause}
            ORDER BY j.layer, j.job_id
            """,
            tuple(job_params),
        ).fetchall()

        latest_dt = conn.execute(
            f"SELECT MAX(dt) FROM meta_dq_result WHERE {dq_clause}", tuple(dq_params)
        ).fetchone()[0]
        failed_rows = conn.execute(
            f"SELECT severity, COUNT(*) AS n FROM meta_dq_result"
            f" WHERE passed = 0 AND dt = ? AND {dq_clause} GROUP BY severity",
            (latest_dt, *dq_params),
        ).fetchall()
        watermark = _dataset_watermark(conn, dataset)
    finally:
        conn.close()

    failed = {row["severity"]: row["n"] for row in failed_rows}
    layers = []
    for layer in _LAYER_ORDER:
        jobs = [dict(row) for row in rows if row["layer"] == layer]
        layers.append(
            {
                "layer": layer,
                "job_count": len(jobs),
                "failed_jobs": sum(1 for job in jobs if job["status"] != "success"),
                "latest_started_at": max((job["started_at"] or "" for job in jobs), default=""),
                "latest_dt": max((job["dt"] or "" for job in jobs), default=""),
                "rows_out": sum(int(job["rows_out"] or 0) for job in jobs),
                "jobs": jobs,
            }
        )
    return {
        "dataset": dataset,
        "title": _DATASETS[dataset]["title"],
        "watermark": watermark,
        "dq_latest_dt": latest_dt,
        "dq_failed": {
            "block": failed.get("block", 0),
            "warn": failed.get("warn", 0),
            "info": failed.get("info", 0),
        },
        "layers": layers,
    }


@app.get("/dq/detail")
def dq_detail(
    dt: str | None = None,
    table: str | None = None,
    dataset: str = Query("real", pattern="^(real|synthetic)$"),
    limit: int = Query(200, ge=1, le=1000),
) -> dict:
    """失败规则明细；可按日期 / 表 / 数据源过滤，供质量窗口下钻。"""

    dq_clause, dq_params = _dq_scope(dataset)
    where = ["passed = 0", dq_clause]
    params: list = list(dq_params)
    if dt:
        where.append("dt = ?")
        params.append(dt)
    if table:
        where.append("table_name = ?")
        params.append(table)
    params.append(limit)

    conn = connect()
    try:
        rows = conn.execute(
            "SELECT table_name, dt, rule_code, severity, metric_value, threshold, detail"
            f" FROM meta_dq_result WHERE {' AND '.join(where)}"
            " ORDER BY dt DESC, severity DESC, table_name, rule_code LIMIT ?",
            tuple(params),
        ).fetchall()
    finally:
        conn.close()
    return {"dataset": dataset, "dt": dt or "ALL", "table": table or "ALL", "failures": [dict(row) for row in rows]}


# ===========================================================================
# 数据入库接口
#
# 两条入口分别对应两条链路：
# - /ingest/upload  Excel → real ODS，逻辑复用 pipeline/real/ingest.run
# - /ingest/landing JSON  → synthetic ODS，逻辑对齐 pipeline/etl_ods.load_day
# 两者都是「先删后插 + 单次事务」，重复提交同一份数据结果一致。
# ===========================================================================

MAX_UPLOAD_BYTES = 200 * 1024 * 1024
_SUFFIXES = {".xlsx", ".xlsm"}


class LandingPush(BaseModel):
    """合成链路 ODS 推送体。data 的 key 为 orders / coupons / events。"""

    dt: str
    mode: Literal["replace", "append"] = "replace"
    data: dict[str, list[dict]]


def _cell(v):
    """JSON 值 → 可绑定到 DB 的值：嵌套对象/数组序列化成字符串。"""
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def _bump_watermark(conn, source: str, dt: str) -> None:
    """水位只升不降；SQLite / MySQL 通用写法，避免依赖 ON CONFLICT。"""
    row = conn.execute(
        "SELECT last_dt FROM meta_watermark WHERE source_table = ?", (source,)
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO meta_watermark (source_table, last_dt, updated_at) VALUES (?, ?, ?)",
            (source, dt, now()),
        )
        return
    last = row[0] or ""
    conn.execute(
        "UPDATE meta_watermark SET last_dt = ?, updated_at = ? WHERE source_table = ?",
        (max(last, dt), now(), source),
    )


@app.post("/ingest/upload")
async def ingest_upload(
    file: UploadFile = File(..., description="运营「日常数据看板」xlsx"),
    sheet: str = Query("all", description="all 或 fin/coupon/capacity/..."),
    dry_run: bool = Query(False, description="只解析预览，不写库"),
    backup: bool = Query(True, description="切换前备份目标表"),
    allow_empty: bool = Query(False, description="允许 0 行覆盖目标表"),
) -> dict:
    """Excel 上传 → 真实链路 ODS。

    dry_run=true 只解析并返回新旧行数对比；
    正式入库先写 staging，校验通过后整批原子切换，切换前自动备份。
    上传文件会落到临时目录，处理完立即删除。
    """

    from pipeline.real import ingest as real_ingest, lineage as real_lineage

    if sheet != "all" and sheet not in real_ingest.TABLES:
        raise HTTPException(
            status_code=400,
            detail=f"未知 sheet：{sheet}；可选 all/{'/'.join(real_ingest.TABLES)}",
        )
    suffix = Path(file.filename or "").suffix.lower()
    if suffix not in _SUFFIXES:
        raise HTTPException(status_code=400, detail="只接受 .xlsx / .xlsm 文件")

    started = time.time()
    tmp_fd, tmp_name = tempfile.mkstemp(suffix=suffix)
    try:
        size = 0
        with open(tmp_fd, "wb") as out:
            while chunk := await file.read(1024 * 1024):
                size += len(chunk)
                if size > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=f"文件超过 {MAX_UPLOAD_BYTES // (1024 * 1024)}MB 上限",
                    )
                out.write(chunk)

        if dry_run:
            preview = await run_in_threadpool(real_ingest.preview, tmp_name, sheet)
            warnings: list[str] = []
            conn = connect()
            try:
                for name, item in preview.items():
                    current = conn.execute(
                        f"SELECT COUNT(*) FROM {item['table']}"
                    ).fetchone()[0]
                    item["current_rows"] = current
                    item["delta"] = item["rows"] - current
                    if item["rows"] == 0:
                        warnings.append(f"{name}: 解析到 0 行，正式入库会被拒绝")
                    elif current and abs(item["delta"]) / current > 0.5:
                        warnings.append(
                            f"{name}: 行数变化 {item['delta']:+d}，"
                            f"超过当前 {current} 行的 50%"
                        )
            finally:
                conn.close()
            return {
                "status": "preview",
                "source": file.filename,
                "sheet": sheet,
                "tables": preview,
                "warnings": warnings,
                "duration_ms": int((time.time() - started) * 1000),
            }

        try:
            result = await run_in_threadpool(
                real_ingest.run, tmp_name, sheet, False, backup, allow_empty
            )
        except real_ingest.IngestError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        conn = connect()
        try:
            with conn:
                real_lineage.register(conn)
        finally:
            conn.close()
    finally:
        Path(tmp_name).unlink(missing_ok=True)

    tables = result["tables"]
    return {
        "status": "success",
        "source": file.filename,
        "sheet": sheet,
        "tables": tables,
        "rows_total": sum(tables.values()),
        "backup": result.get("backup"),
        "duration_ms": int((time.time() - started) * 1000),
    }


@app.post("/ingest/landing")
def ingest_landing(payload: LandingPush) -> dict:
    """JSON 推送 → 合成链路 ODS（orders / coupons / events）。

    mode=replace（默认）按 dt 覆盖，mode=append 追加。
    """

    try:
        dt = date.fromisoformat(payload.dt).isoformat()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="dt 需为 YYYY-MM-DD") from exc

    if not payload.data:
        raise HTTPException(status_code=400, detail="data 不能为空")

    unknown_tables = set(payload.data) - set(etl_ods.FACT_TABLES)
    if unknown_tables:
        raise HTTPException(
            status_code=400,
            detail=f"未知表：{', '.join(sorted(unknown_tables))}；"
                   f"可选 {', '.join(etl_ods.FACT_TABLES)}",
        )
    for kind, rows in payload.data.items():
        allowed = set(etl_ods.FACT_TABLES[kind]["columns"])
        for i, row in enumerate(rows):
            if not isinstance(row, dict):
                raise HTTPException(status_code=400, detail=f"{kind}[{i}] 不是 JSON 对象")
            bad = set(row) - allowed
            if bad:
                raise HTTPException(
                    status_code=400,
                    detail=f"{kind}[{i}] 含未知字段：{', '.join(sorted(bad))}",
                )

    started = time.time()
    counts: dict[str, int] = {}
    conn = connect()
    try:
        with conn:
            for kind, rows in payload.data.items():
                table = etl_ods.FACT_TABLES[kind]["table"]
                cols = etl_ods.FACT_TABLES[kind]["columns"]
                if payload.mode == "replace":
                    conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
                if rows:
                    placeholders = ",".join("?" * len(cols))
                    conn.executemany(
                        f"INSERT INTO {table} ({','.join(cols)}) VALUES ({placeholders})",
                        [
                            tuple(dt if c == "dt" else _cell(row.get(c)) for c in cols)
                            for row in rows
                        ],
                    )
                counts[kind] = len(rows)

            total = sum(counts.values())
            _bump_watermark(conn, "landing", dt)
            record_run(
                conn, etl_ods.JOB_FACT, "ODS",
                ",".join(etl_ods.FACT_TABLES[k]["table"] for k in payload.data),
                dt, "incr", total, total, int((time.time() - started) * 1000),
            )
    finally:
        conn.close()

    return {
        "status": "success",
        "dt": dt,
        "mode": payload.mode,
        "tables": counts,
        "rows_total": total,
        "duration_ms": int((time.time() - started) * 1000),
    }


class RestoreRequest(BaseModel):
    backup: str
    tables: list[str] | None = None


@app.get("/ingest/backups")
def ingest_backups() -> dict:
    """列出可用备份（data/backup/ingest_*.db），最新在前。"""
    from pipeline.real import ingest as real_ingest

    return {"backups": real_ingest.list_backups()}


@app.post("/ingest/restore")
def ingest_restore(payload: RestoreRequest) -> dict:
    """用备份整批覆盖 ODS 表；只允许备份目录内的 .db 文件。"""
    from pipeline.real import ingest as real_ingest

    try:
        result = real_ingest.restore(payload.backup, payload.tables)
    except real_ingest.IngestError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"status": "success", **result}


class AgentChat(BaseModel):
    message: str
    max_steps: int = 4


@app.post("/agent/chat")
def agent_chat(payload: AgentChat) -> dict:
    """自然语言取数/运维问答；只读工具，写操作仍走入库页的人工确认。"""
    from agent.agent import run_agent

    return run_agent(payload.message, payload.max_steps)


@app.get("/agent/quality-brief")
def agent_quality_brief(
    dt: str | None = Query(None, description="YYYY-MM-DD，默认最新一天"),
    use_llm: bool = Query(True, description="是否用 LLM 生成简报"),
) -> dict:
    """质量值班巡检：简报 + 异常归因 + 处置建议，并落一份 HTML 报告。"""
    from agent.quality_watch import inspect_quality, write_html

    report = inspect_quality(dt=dt, use_llm=use_llm)
    report["report_path"] = str(write_html(report))
    return report


# ===========================================================================
# 司机商城：API 挂在 /api/mall 前缀，静态页挂 /mall
# mount 必须放在所有路由注册之后，否则会截住同前缀的 API 请求。
# ===========================================================================

app.include_router(mall_router)
app.mount("/mall", StaticFiles(directory=ROOT / "mall", html=True), name="mall")

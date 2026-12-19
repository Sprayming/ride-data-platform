"""数据中台零依赖看板生成器。

设计取向：入口是「清洗链路能不能跑通」，核心是「数据质量敢不敢用」，
指标查询留给下游 BI，不在这里堆图表。

库中只保留真实链路：pipeline/real 导入运营 Excel（2026-01 ~ 2026-10）。
合成数据已清理，datagen 产物不再参与看板。

生成：
    cd ecom-data-platform
    .venv/bin/python dashboard/render_dashboard.py

输出：
    dashboard/reports/latest.html（同时写 index.html）
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.db import connect  # noqa: E402

REPORTS_DIR = Path(__file__).resolve().parent / "reports"
LAYERS = ("ODS", "DWD", "DWS", "ADS")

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
DATASET_SPECS = {
    "real": {
        "title": "真实数据",
        "description": "运营 Excel 导入 · 2026-01 ~ 2026-10 · 商城实物订单与权益卡退款",
        "job_clause": "j.job_id LIKE 'real_%'",
        "dq_tables": _REAL_DQ_TABLES,
        "lineage_note": "",
    },
}


def _rows(conn, sql: str, params: tuple = ()) -> list[dict]:
    return [dict(row) for row in conn.execute(sql, params).fetchall()]


def _dq_clause(tables: tuple[str, ...]) -> str:
    return "table_name IN ({})".format(",".join("'%s'" % table for table in tables))


def _watermark(conn, clause: str) -> str:
    value = conn.execute(
        f"SELECT MAX(dt) FROM meta_job_run WHERE {clause.replace('j.', '')} AND dt <> 'ALL'"
    ).fetchone()[0]
    return value or ""


def _build_dataset(conn, key: str) -> dict:
    spec = DATASET_SPECS[key]
    job_clause = spec["job_clause"]
    dq_clause = _dq_clause(spec["dq_tables"])
    watermark = _watermark(conn, job_clause)

    jobs = _rows(
        conn,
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
    )

    latest_dt = conn.execute(
        f"SELECT MAX(dt) FROM meta_dq_result WHERE {dq_clause}"
    ).fetchone()[0] or ""
    dq_total = conn.execute(
        f"SELECT COUNT(*) FROM meta_dq_result WHERE dt = ? AND severity != 'info'"
        f" AND {dq_clause}", (latest_dt,)
    ).fetchone()[0]
    dq_passed = conn.execute(
        f"SELECT COUNT(*) FROM meta_dq_result WHERE dt = ? AND passed = 1"
        f" AND severity != 'info' AND {dq_clause}",
        (latest_dt,),
    ).fetchone()[0]
    block_failed = conn.execute(
        f"SELECT COUNT(*) FROM meta_dq_result WHERE dt = ? AND passed = 0"
        f" AND severity = 'block' AND {dq_clause}",
        (latest_dt,),
    ).fetchone()[0]
    warn_failed = conn.execute(
        f"SELECT COUNT(*) FROM meta_dq_result WHERE dt = ? AND passed = 0"
        f" AND severity = 'warn' AND {dq_clause}",
        (latest_dt,),
    ).fetchone()[0]
    baseline_failed = conn.execute(
        f"SELECT COUNT(*) FROM meta_dq_result WHERE dt = ? AND passed = 0"
        f" AND severity = 'info' AND {dq_clause}",
        (latest_dt,),
    ).fetchone()[0]
    rule_count = conn.execute(
        f"SELECT COUNT(DISTINCT rule_code) FROM meta_dq_result WHERE {dq_clause}"
    ).fetchone()[0]
    table_count = conn.execute(
        f"SELECT COUNT(DISTINCT table_name) FROM meta_dq_result WHERE {dq_clause}"
    ).fetchone()[0]

    dates = [
        row[0]
        for row in conn.execute(
            f"SELECT DISTINCT dt FROM meta_dq_result WHERE {dq_clause}"
            " ORDER BY dt DESC LIMIT 14"
        ).fetchall()
    ]
    matrix_rows: list[dict] = []
    if dates:
        placeholders = ",".join("?" for _ in dates)
        matrix_rows = _rows(
            conn,
            "SELECT table_name, rule_code, severity, dt, MIN(passed) AS passed"
            " FROM meta_dq_result"
            f" WHERE dt IN ({placeholders}) AND severity != 'info' AND {dq_clause}"
            " GROUP BY table_name, rule_code, dt",
            tuple(dates),
        )

    failures = _rows(
        conn,
        "SELECT table_name, dt, rule_code, severity, metric_value, threshold, detail"
        f" FROM meta_dq_result WHERE passed = 0 AND severity != 'info' AND {dq_clause}"
        " ORDER BY dt DESC, CASE severity WHEN 'block' THEN 0 ELSE 1 END, table_name, rule_code"
        " LIMIT 60",
    )
    baseline = _rows(
        conn,
        "SELECT table_name, dt, rule_code, severity, metric_value, threshold, detail"
        f" FROM meta_dq_result WHERE dt = ? AND passed = 0 AND severity = 'info'"
        f" AND {dq_clause}"
        " ORDER BY table_name, rule_code LIMIT 20",
        (latest_dt,),
    )
    lineage_filter = "job_id LIKE 'real_%'"
    lineage = _rows(
        conn,
        "SELECT upstream_table, downstream_table, job_id, transform_desc"
        f" FROM meta_lineage_edge WHERE {lineage_filter}"
        " ORDER BY job_id, edge_id",
    )

    # 矩阵：行 = 表 + 规则，列 = 最近 14 个有数据的日期
    index: dict[tuple[str, str], dict] = {}
    for row in matrix_rows:
        item = index.setdefault(
            (row["table_name"], row["rule_code"]),
            {
                "table": row["table_name"],
                "rule": row["rule_code"],
                "severity": row["severity"],
                "cells_by_date": {},
            },
        )
        item["cells_by_date"][row["dt"]] = row["passed"]
    matrix = []
    for item in index.values():
        cells = [item["cells_by_date"].get(date) for date in dates]
        if any(cell == 0 for cell in cells) or item["severity"] == "block":
            matrix.append(
                {
                    "table": item["table"],
                    "rule": item["rule"],
                    "severity": item["severity"],
                    "cells": cells,
                }
            )
    matrix.sort(key=lambda item: (0 if item["severity"] == "block" else 1, item["table"], item["rule"]))

    layers = []
    for layer in LAYERS:
        layer_jobs = [job for job in jobs if job["layer"] == layer]
        layers.append(
            {
                "layer": layer,
                "job_count": len(layer_jobs),
                "failed_jobs": sum(1 for job in layer_jobs if job["status"] != "success"),
                "latest_started_at": max(
                    (job["started_at"] or "" for job in layer_jobs), default=""
                ),
                "latest_dt": max((job["dt"] or "" for job in layer_jobs), default=""),
                "rows_out": sum(int(job["rows_out"] or 0) for job in layer_jobs),
                "jobs": layer_jobs,
            }
        )

    return {
        "meta": {"key": key, "title": spec["title"], "description": spec["description"]},
        "watermark": watermark,
        "dq_latest_dt": latest_dt,
        "summary": {
            "job_count": len(jobs),
            "failed_jobs": sum(1 for job in jobs if job["status"] != "success"),
            "last_run_at": max((job["started_at"] or "" for job in jobs), default=""),
            "dq_total": dq_total,
            "dq_passed": dq_passed,
            "dq_pass_rate": round(dq_passed / dq_total, 4) if dq_total else None,
            "block_failed": block_failed,
            "warn_failed": warn_failed,
            "baseline_failed": baseline_failed,
            "rule_count": rule_count,
            "table_count": table_count,
        },
        "layers": layers,
        "dq": {"dates": dates, "matrix": matrix, "failures": failures, "baseline": baseline},
        "lineage": lineage,
        "lineage_note": spec["lineage_note"],
    }


def _build_goods(conn) -> dict:
    """商城板块：品类结构、实物子类、运费区分布、权益卡退款。"""
    categories = _rows(
        conn,
        """
        SELECT category,
               ROUND(SUM(order_cnt), 0) AS order_cnt,
               ROUND(SUM(gmv), 2) AS gmv,
               ROUND(SUM(freight_income), 2) AS freight_income,
               ROUND(SUM(refund_amount), 2) AS refund_amount
        FROM ads_mall_category_day
        GROUP BY category
        ORDER BY gmv DESC
        """,
    )
    total_gmv = sum(float(r["gmv"] or 0) for r in categories)
    for row in categories:
        row["share"] = round(float(row["gmv"] or 0) / total_gmv, 4) if total_gmv else None

    sub_categories = _rows(
        conn,
        """
        SELECT sub_category,
               SUM(order_cnt) AS order_cnt,
               ROUND(SUM(goods_amount), 2) AS goods_amount,
               ROUND(SUM(freight_amount), 2) AS freight_income,
               ROUND(SUM(gmv), 2) AS gmv,
               SUM(refund_orders) AS refund_orders,
               ROUND(SUM(refund_amount), 2) AS refund_amount
        FROM ads_goods_city_day
        GROUP BY sub_category
        ORDER BY gmv DESC
        """,
    )

    skus = _rows(
        conn,
        """
        SELECT category, COUNT(*) AS product_cnt, COUNT(DISTINCT sub_category) AS sub_cnt
        FROM dim_product
        GROUP BY category
        """,
    )
    sku_top = _rows(
        conn,
        """
        SELECT sub_category, COUNT(*) AS product_cnt
        FROM dim_product WHERE category = 'physical'
        GROUP BY sub_category ORDER BY product_cnt DESC, sub_category LIMIT 10
        """,
    )

    zones = _rows(
        conn,
        """
        SELECT freight_zone,
               SUM(order_cnt) AS order_cnt,
               ROUND(SUM(freight_amount), 2) AS freight_income,
               SUM(refund_orders) AS refund_orders
        FROM ads_goods_city_day
        GROUP BY freight_zone
        ORDER BY order_cnt DESC
        """,
    )
    zone_total = sum(int(z["order_cnt"] or 0) for z in zones)
    for row in zones:
        row["share"] = round((row["order_cnt"] or 0) / zone_total, 4) if zone_total else None
        row["avg_fee"] = (
            round(float(row["freight_income"] or 0) / row["order_cnt"], 2)
            if row["order_cnt"] else None
        )

    summary = dict(
        conn.execute(
            """
            SELECT COALESCE(SUM(apply_cnt), 0) AS apply_cnt,
                   COALESCE(SUM(approved_cnt), 0) AS approved_cnt,
                   COALESCE(SUM(rejected_redeem_cnt), 0) AS rejected_redeem_cnt,
                   COALESCE(ROUND(SUM(refund_amount), 2), 0) AS refund_amount,
                   COALESCE(ROUND(SUM(apply_amount), 2), 0) AS apply_amount
            FROM ads_card_refund_city_day
            """
        ).fetchone()
    )
    summary["approve_rate"] = (
        round(summary["approved_cnt"] / summary["apply_cnt"], 4) if summary["apply_cnt"] else None
    )
    freight_total = sum(float(z["freight_income"] or 0) for z in zones)
    physical_orders = sum(
        int(r["order_cnt"] or 0) for r in categories if r["category"] == "physical"
    )
    return {
        "categories": categories,
        "sub_categories": sub_categories,
        "skus": skus,
        "sku_top": sku_top,
        "zones": zones,
        "summary": summary,
        "totals": {
            "gmv": round(total_gmv, 2),
            "freight_income": round(freight_total, 2),
            "physical_orders": physical_orders,
        },
    }


def build_payload() -> dict:
    conn = connect()
    try:
        datasets = {key: _build_dataset(conn, key) for key in DATASET_SPECS}
        goods = _build_goods(conn)
    finally:
        conn.close()
    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "default": "real",
        "goods": goods,
        "datasets": datasets,
    }


_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>电商数据中台 · 数据资产体检</title>
<style>
:root{
  --bg:#0b0e14; --surface:#141922; --surface-2:#1b2230; --border:#273042;
  --text:#e6e9ef; --muted:#8b95a7; --brand:#3ddc97; --blue:#5b9dff;
  --amber:#f0b429; --red:#ff6b6b; --purple:#b48cff;
  --radius:10px; --mono:ui-monospace,SFMono-Regular,Menlo,monospace;
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);
  font:14px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC",sans-serif}
header{position:sticky;top:0;z-index:10;background:rgba(11,14,20,.95);
  border-bottom:1px solid var(--border);backdrop-filter:blur(8px)}
.header-inner{max-width:1280px;margin:0 auto;padding:16px 24px 0}
.header-top{display:flex;justify-content:space-between;align-items:flex-start;gap:16px;flex-wrap:wrap}
h1{font-size:18px;margin:0 0 2px;font-weight:650}
.sub{color:var(--muted);font-size:12px}
.ingest-form{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
.ingest-form input[type=file]{color:var(--muted);font-size:12px;max-width:100%}
.ingest-form select,.ingest-form button{background:var(--surface-2);color:var(--text);
  border:1px solid var(--border);border-radius:6px;padding:7px 10px;font-size:12px}
.ingest-form button{background:var(--brand);color:#06110c;border:none;font-weight:600;cursor:pointer}
.ingest-form button:disabled{opacity:.5;cursor:default}
.restore-btn{background:var(--surface-2);color:var(--text);border:1px solid var(--border);
  border-radius:6px;padding:4px 10px;font-size:12px;cursor:pointer}
.restore-btn:hover{border-color:var(--brand);color:var(--brand)}
.warn-text{color:var(--amber)}
a{color:var(--blue);text-decoration:none}
nav{display:flex;gap:4px;margin-top:14px;overflow-x:auto}
nav button{background:none;border:none;color:var(--muted);padding:9px 14px;
  font-size:13px;border-bottom:2px solid transparent;cursor:pointer;white-space:nowrap}
nav button:hover{color:var(--text)}
nav button.active{color:var(--brand);border-bottom-color:var(--brand);font-weight:600}
main{max-width:1280px;margin:0 auto;padding:22px 24px 60px}
section{display:none}
section.active{display:block}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:14px;margin-bottom:20px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:var(--radius);padding:15px 16px}
.card .label{color:var(--muted);font-size:12px;margin-bottom:7px}
.card .value{font-size:26px;font-weight:650;letter-spacing:-.5px}
.card .foot{color:var(--muted);font-size:12px;margin-top:5px}
.card.ok .value{color:var(--brand)} .card.warn .value{color:var(--amber)} .card.bad .value{color:var(--red)}
.panel{background:var(--surface);border:1px solid var(--border);border-radius:var(--radius);
  padding:18px;margin-bottom:18px}
.panel h2{font-size:15px;margin:0 0 4px;font-weight:600}
.panel .hint{color:var(--muted);font-size:12px;margin:0 0 14px}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:9px 10px;border-bottom:1px solid var(--border);vertical-align:top}
th{color:var(--muted);font-weight:500;font-size:12px}
tbody tr:hover{background:var(--surface-2)}
tbody tr:last-child td{border-bottom:none}
.num{text-align:right;font-variant-numeric:tabular-nums}
.mono{font-family:var(--mono);font-size:12px}
.muted{color:var(--muted)}
.pill{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600}
.pill.ok{background:rgba(61,220,151,.14);color:var(--brand)}
.pill.bad{background:rgba(255,107,107,.14);color:var(--red)}
.pill.warn{background:rgba(240,180,41,.14);color:var(--amber)}
.pill.na{background:rgba(139,149,167,.16);color:var(--muted)}
.layer-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin-bottom:18px}
@media(max-width:900px){.layer-grid{grid-template-columns:repeat(2,1fr)}}
.layer{background:var(--surface);border:1px solid var(--border);border-radius:var(--radius);padding:16px;position:relative}
.layer.fail{border-color:rgba(255,107,107,.45)}
.layer.ok{border-color:rgba(61,220,151,.35)}
.layer .name{font-family:var(--mono);font-size:13px;color:var(--muted)}
.layer .status{font-size:19px;font-weight:650;margin:8px 0 4px}
.layer .meta{font-size:12px;color:var(--muted);line-height:1.7}
.arrow{position:absolute;right:-11px;top:50%;transform:translateY(-50%);
  color:var(--muted);font-size:16px;z-index:2}
@media(max-width:900px){.arrow{display:none}}
.matrix-wrap{overflow-x:auto;border:1px solid var(--border);border-radius:8px}
.matrix{border-collapse:separate;border-spacing:0;min-width:760px}
.matrix th,.matrix td{padding:6px 8px;border-bottom:1px solid var(--border);font-size:11.5px;white-space:nowrap}
.matrix th.sticky,.matrix td.sticky{position:sticky;left:0;background:var(--surface);z-index:1}
.matrix td.cell{text-align:center;font-family:var(--mono)}
.cell-ok{background:rgba(61,220,151,.18);color:var(--brand)}
.cell-bad{background:rgba(255,107,107,.22);color:var(--red)}
.cell-empty{background:rgba(139,149,167,.08);color:#4a5468}
.legend{display:flex;gap:16px;flex-wrap:wrap;font-size:12px;color:var(--muted);margin-top:10px}
.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px}
.empty{color:var(--muted);padding:24px;text-align:center;font-size:13px}
.edge{display:grid;grid-template-columns:1fr 26px 1fr;gap:8px;align-items:center;
  padding:9px 10px;border-bottom:1px solid var(--border);font-family:var(--mono);font-size:12px}
.edge:last-child{border-bottom:none}
.edge .to{color:var(--brand)}
.edge .why{grid-column:1/-1;color:var(--muted);font-family:inherit;font-size:12px;margin-top:2px}
</style>
</head>
<body>
<header>
  <div class="header-inner">
    <div class="header-top">
      <div>
        <h1>电商数据中台 · 数据资产体检</h1>
        <div class="sub" id="subtitle"></div>
      </div>
    </div>
    <nav id="tabs">
      <button data-tab="overview" class="active">总览</button>
      <button data-tab="goods">商品与运费</button>
      <button data-tab="runs">跑批明细</button>
      <button data-tab="dq">数据质量</button>
      <button data-tab="lineage">血缘</button>
      <button data-tab="ingest">数据入库</button>
      <button data-tab="agent">Agent</button>
    </nav>
  </div>
</header>
<main>
  <section id="tab-overview" class="active"></section>
  <section id="tab-goods"></section>
  <section id="tab-runs"></section>
  <section id="tab-dq"></section>
  <section id="tab-lineage"></section>
  <section id="tab-ingest"></section>
  <section id="tab-agent"></section>
</main>
<script>
const DATA = __DATA__;
const API_BASE = "http://127.0.0.1:8090";
let DATASET = DATA.default;
const D = () => DATA.datasets[DATASET];
const $ = (sel) => document.querySelector(sel);
const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({
  "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const pct = (v) => v == null ? "—" : (v * 100).toFixed(1) + "%";
const num = (v) => v == null ? "—" : Number(v).toLocaleString();
const ms = (v) => v == null ? "—" : (v >= 1000 ? (v / 1000).toFixed(2) + " s" : Math.round(v) + " ms");
const statusPill = (s) => s === "success"
  ? '<span class="pill ok">success</span>'
  : (s === "running" ? '<span class="pill warn">running</span>' : '<span class="pill bad">' + esc(s) + '</span>');

function overview() {
  const d = D();
  const s = d.summary;
  const layers = d.layers.map((layer, i) => {
    const fail = layer.failed_jobs > 0;
    return `<div class="layer ${fail ? "fail" : "ok"}">
      <div class="name">${esc(layer.layer)}</div>
      <div class="status">${fail ? "⚠ " + layer.failed_jobs + " 个任务异常" : "✓ 全部成功"}</div>
      <div class="meta">
        任务 ${layer.job_count} 个 · 最新 dt ${esc(layer.latest_dt || "—")}<br>
        产出 ${num(layer.rows_out)} 行<br>
        最近 ${esc(layer.latest_started_at || "—")}
      </div>
      ${i < d.layers.length - 1 ? '<div class="arrow">→</div>' : ""}
    </div>`;
  }).join("");

  const failedJobs = [];
  d.layers.forEach(layer => layer.jobs.forEach(job => {
    if (job.status !== "success") failedJobs.push(job);
  }));
  const recentFailures = d.dq.failures.slice(0, 8);
  const failureRows = recentFailures.map(f => `<tr>
    <td>${f.severity === "block" ? '<span class="pill bad">block</span>' : '<span class="pill warn">warn</span>'}</td>
    <td class="mono">${esc(f.dt)}</td>
    <td>${esc(f.table_name)}</td>
    <td class="mono">${esc(f.rule_code)}</td>
    <td class="num">${f.metric_value}</td>
    <td class="muted">${esc(f.detail)}</td>
  </tr>`).join("");

  $("#tab-overview").innerHTML = `
    <div class="cards">
      <div class="card ${s.block_failed ? "bad" : "ok"}">
        <div class="label">数据水位</div>
        <div class="value">${esc(d.watermark || "—")}</div>
        <div class="foot">质量评测日 ${esc(d.dq_latest_dt || "—")}</div>
      </div>
      <div class="card ${s.failed_jobs ? "bad" : "ok"}">
        <div class="label">最近跑批</div>
        <div class="value">${s.failed_jobs ? s.failed_jobs + " 失败" : "全部成功"}</div>
        <div class="foot">${s.job_count} 个任务 · ${esc(s.last_run_at || "—")}</div>
      </div>
      <div class="card ${s.block_failed ? "bad" : "ok"}">
        <div class="label">阻断级质量失败</div>
        <div class="value">${s.block_failed}</div>
        <div class="foot">警告级 ${s.warn_failed} 条</div>
      </div>
      <div class="card ${s.dq_pass_rate >= 0.98 ? "ok" : "warn"}">
        <div class="label">质量通过率（最近一天）</div>
        <div class="value">${pct(s.dq_pass_rate)}</div>
        <div class="foot">${s.dq_passed}/${s.dq_total} 条规则</div>
      </div>
    </div>

    <div class="panel">
      <h2>清洗链路</h2>
      <p class="hint">ODS → DWD → DWS → ADS，每层取各任务最近一次跑批。红色表示该层有任务非 success。</p>
      <div class="layer-grid">${layers}</div>
    </div>

    <div class="panel">
      <h2>最近异常跑批</h2>
      <p class="hint">非 success 的任务；正常时应为空。</p>
      ${failedJobs.length ? `<table><thead><tr><th>层</th><th>任务</th><th>dt</th><th>状态</th><th class="num">耗时</th></tr></thead><tbody>
        ${failedJobs.map(j => `<tr><td>${esc(j.layer)}</td><td class="mono">${esc(j.job_id)}</td>
        <td class="mono">${esc(j.dt)}</td><td>${statusPill(j.status)}</td><td class="num">${ms(j.duration_ms)}</td></tr>`).join("")}
      </tbody></table>` : '<div class="empty">所有任务最近一次跑批均成功</div>'}
    </div>

    <div class="panel">
      <h2>最新质量红灯</h2>
      <p class="hint">只列失败规则；block 级应优先处理，它会污染下游。</p>
      ${failureRows ? `<table><thead><tr><th>级别</th><th>dt</th><th>表</th><th>规则</th><th class="num">指标值</th><th>说明</th></tr></thead><tbody>${failureRows}</tbody></table>` : '<div class="empty">最近没有失败规则</div>'}
    </div>`;
}

function runs() {
  const d = D();
  const sections = d.layers.map(layer => `
    <div class="panel">
      <h2>${esc(layer.layer)} 层</h2>
      <p class="hint">${layer.job_count} 个任务 · 最近 ${esc(layer.latest_started_at || "—")}</p>
      <table>
        <thead><tr><th>任务</th><th>dt</th><th>类型</th><th>状态</th><th class="num">入行数</th><th class="num">出行数</th><th class="num">耗时</th><th>最近运行</th></tr></thead>
        <tbody>${layer.jobs.map(j => `<tr>
          <td class="mono">${esc(j.job_id)}</td>
          <td class="mono">${esc(j.dt)}</td>
          <td>${esc(j.run_type)}</td>
          <td>${statusPill(j.status)}</td>
          <td class="num">${num(j.rows_in)}</td>
          <td class="num">${num(j.rows_out)}</td>
          <td class="num">${ms(j.duration_ms)}</td>
          <td class="mono muted">${esc(j.started_at)}</td>
        </tr>`).join("") || '<tr><td colspan="8" class="empty">该层暂无跑批记录</td></tr>'}</tbody>
      </table>
    </div>`).join("");
  $("#tab-runs").innerHTML = sections;
}

async function runQualityBrief() {
  const status = $("#brief-status");
  const box = $("#brief-result");
  status.textContent = "巡检中…";
  box.innerHTML = "";
  try {
    const resp = await fetch(`${API_BASE}/agent/quality-brief`);
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.detail || ("HTTP " + resp.status));
    status.textContent = `${data.dt} · 规则 ${data.summary.rules} 条 · block ${data.summary.block_failed} / warn ${data.summary.warn_failed}`;
    const alerts = (data.alerts || []).map(a => `<tr>
      <td>${a.level === "block" ? '<span class="pill bad">block</span>' : '<span class="pill warn">warn</span>'}</td>
      <td class="mono">${esc(a.table)}</td>
      <td class="mono">${esc(a.rule)}</td>
      <td class="num">${a.value}</td>
      <td class="mono muted">${esc(a.owner_job)}</td>
      <td>${esc(a.suggestion)}</td>
    </tr>`).join("");
    box.innerHTML = `
      <div class="panel"><h2>值班结论</h2><p style="white-space:pre-wrap;line-height:1.8">${esc(data.brief)}</p></div>
      ${alerts ? `<table><thead><tr><th>级别</th><th>表</th><th>规则</th><th class="num">指标值</th><th>归属批次</th><th>建议</th></tr></thead><tbody>${alerts}</tbody></table>` : '<div class="empty">没有失败规则</div>'}
      <p class="hint" style="margin-top:10px">报告已写入 <span class="mono">dashboard/reports/quality_brief_latest.html</span></p>`;
  } catch (e) {
    status.textContent = "生成失败：" + e.message;
  }
}

function dq() {
  const d = D();
  const s = d.summary;
  const dates = d.dq.dates;
  const head = dates.map(date => `<th>${esc(date.slice(5))}</th>`).join("");
  const body = d.dq.matrix.map(row => {
    const cells = row.cells.map((cell, i) => {
      const cls = cell === 1 ? "cell-ok" : (cell === 0 ? "cell-bad" : "cell-empty");
      const text = cell === 1 ? "✓" : (cell === 0 ? "✗" : "·");
      return `<td class="cell ${cls}" title="${esc(row.table)} · ${esc(row.rule)} · ${esc(dates[i])}">${text}</td>`;
    }).join("");
    return `<tr>
      <td class="sticky mono">${esc(row.table)}</td>
      <td class="sticky mono" style="left:150px">${esc(row.rule)}</td>
      <td>${row.severity === "block" ? '<span class="pill bad">block</span>' : '<span class="pill warn">warn</span>'}</td>
      ${cells}
    </tr>`;
  }).join("");
  const failures = d.dq.failures.map(f => `<tr>
    <td class="mono">${esc(f.dt)}</td>
    <td>${esc(f.table_name)}</td>
    <td class="mono">${esc(f.rule_code)}</td>
    <td>${f.severity === "block" ? '<span class="pill bad">block</span>' : '<span class="pill warn">warn</span>'}</td>
    <td class="num">${f.metric_value}</td>
    <td class="num muted">${esc(f.threshold)}</td>
    <td class="muted">${esc(f.detail)}</td>
  </tr>`).join("");
  const baseline = d.dq.baseline.map(f => `<tr>
    <td class="mono">${esc(f.dt)}</td>
    <td>${esc(f.table_name)}</td>
    <td class="mono">${esc(f.rule_code)}</td>
    <td class="num">${f.metric_value}</td>
    <td class="muted">${esc(f.detail)}</td>
  </tr>`).join("");

  $("#tab-dq").innerHTML = `
    <div class="panel">
      <h2>质量值班简报</h2>
      <p class="hint">巡检最新一天的真实数据质量，自动归因 block/warn 失败并给出处置建议。</p>
      <div class="ingest-form">
        <button id="brief-run">生成值班简报</button>
        <a href="quality_brief_latest.html" target="_blank" style="color:var(--blue);font-size:12px;padding:7px 4px">打开最近报告</a>
      </div>
      <div class="hint" id="brief-status">尚未生成。</div>
      <div id="brief-result"></div>
    </div>

    <div class="cards">
      <div class="card ${s.block_failed ? "bad" : "ok"}"><div class="label">阻断级失败</div><div class="value">${s.block_failed}</div><div class="foot">最近一天 ${esc(d.dq_latest_dt)}</div></div>
      <div class="card ${s.warn_failed ? "warn" : "ok"}"><div class="label">警告级失败</div><div class="value">${s.warn_failed}</div><div class="foot">不阻塞下游 · 另有 ${s.baseline_failed} 条基线</div></div>
      <div class="card"><div class="label">质量通过率</div><div class="value">${pct(s.dq_pass_rate)}</div><div class="foot">${s.dq_passed}/${s.dq_total} 条检查</div></div>
      <div class="card"><div class="label">覆盖范围</div><div class="value">${s.table_count}</div><div class="foot">${s.rule_count} 条规则</div></div>
    </div>

    <div class="panel">
      <h2>规则 × 日期矩阵（近 14 天）</h2>
      <p class="hint">绿=通过，红=失败，灰=当天无该规则结果。鼠标悬停看表名与规则。</p>
      <div class="matrix-wrap"><table class="matrix">
        <thead><tr><th class="sticky">表</th><th class="sticky" style="left:150px">规则</th><th>级别</th>${head}</tr></thead>
        <tbody>${body || '<tr><td colspan="' + (dates.length + 3) + '" class="empty">暂无质量结果</td></tr>'}</tbody>
      </table></div>
      <div class="legend">
        <span><i style="background:rgba(61,220,151,.6)"></i>通过</span>
        <span><i style="background:rgba(255,107,107,.7)"></i>失败</span>
        <span><i style="background:rgba(139,149,167,.3)"></i>无数据</span>
      </div>
    </div>

    <div class="panel">
      <h2>失败明细（最近 60 条）</h2>
      <p class="hint">已排除已知基线；block 级失败意味着下游数据不可信，应优先排查。</p>
      ${failures ? `<table><thead><tr><th>dt</th><th>表</th><th>规则</th><th>级别</th><th class="num">指标值</th><th class="num">阈值</th><th>说明</th></tr></thead><tbody>${failures}</tbody></table>` : '<div class="empty">没有失败规则</div>'}
    </div>

    <div class="panel">
      <h2>已知基线（不计入失败）</h2>
      <p class="hint">多批次等源结构特征，按批次汇总已兼容，不再计入失败率。</p>
      ${baseline ? `<table><thead><tr><th>dt</th><th>表</th><th>规则</th><th class="num">指标值</th><th>说明</th></tr></thead><tbody>${baseline}</tbody></table>` : '<div class="empty">没有已知基线</div>'}
    </div>`;
  $("#brief-run").addEventListener("click", runQualityBrief);
}

function lineage() {
  const d = D();
  if (!d.lineage.length) {
    $("#tab-lineage").innerHTML = `<div class="panel"><h2>血缘</h2>
      <p class="hint">${esc(d.lineage_note || "暂无血缘记录")}</p>
      <div class="empty">该链路暂无登记的血缘边</div></div>`;
    return;
  }
  const groups = {};
  d.lineage.forEach(edge => {
    (groups[edge.job_id] = groups[edge.job_id] || []).push(edge);
  });
  const note = d.lineage_note ? `<div class="panel"><p class="hint">${esc(d.lineage_note)}</p></div>` : "";
  $("#tab-lineage").innerHTML = note + Object.keys(groups).map(job => `
    <div class="panel">
      <h2>${esc(job)}</h2>
      <p class="hint">${groups[job].length} 条依赖边</p>
      ${groups[job].map(edge => `<div class="edge">
        <span>${esc(edge.upstream_table)}</span><span class="muted">→</span><span class="to">${esc(edge.downstream_table)}</span>
        <div class="why">${esc(edge.transform_desc || "")}</div>
      </div>`).join("")}
    </div>`).join("");
}

function ingestTab() {
  $("#tab-ingest").innerHTML = `
    <div class="panel">
      <h2>Excel 上传 · 真实链路 ODS</h2>
      <p class="hint">先预检再入库：预检只解析不写库；确认后先写 staging，再整批原子切换，切换前自动备份。</p>
      <div class="ingest-form">
        <input type="file" id="ing-file" accept=".xlsx,.xlsm">
        <select id="ing-sheet">
          <option value="all">全部表（all）</option>
          <option value="fin">完单 fin</option>
          <option value="coupon">卡券分天 coupon</option>
          <option value="capacity">运力 capacity</option>
          <option value="bill">账单对账 bill</option>
          <option value="order">订单 order</option>
          <option value="hourly">分时数据 hourly</option>
          <option value="coupon_buyer">卡券买家明细 coupon_buyer</option>
          <option value="marketing">营销数据 marketing</option>
          <option value="revenue">卖卡收入 revenue</option>
        </select>
        <button id="ing-preview">预检</button>
        <button id="ing-submit">确认入库</button>
      </div>
      <div class="hint" id="ing-status">等待操作。单文件上限 200MB。</div>
      <div id="ing-result"></div>
    </div>

    <div class="panel">
      <h2>备份与恢复</h2>
      <p class="hint">每次正式入库前自动备份受影响的 ODS 表，只保留最近 10 份；恢复会整批覆盖当前表。</p>
      <div id="ing-backups"><div class="empty">加载中…</div></div>
    </div>

    <div class="panel">
      <h2>接口入口</h2>
      <p class="hint">本页表单直接调用本机指标服务；也可以走 Swagger 或 curl。</p>
      <div class="edge"><span>POST</span><span class="muted">→</span><span class="to">${API_BASE}/ingest/upload?dry_run=true</span><div class="why">预检：只解析并返回新旧行数对比</div></div>
      <div class="edge"><span>POST</span><span class="muted">→</span><span class="to">${API_BASE}/ingest/upload?sheet=all</span><div class="why">正式入库：staging 原子切换 + 自动备份</div></div>
      <div class="edge"><span>POST</span><span class="muted">→</span><span class="to">${API_BASE}/ingest/restore</span><div class="why">用备份恢复，body: {backup:"ingest_xxx.db"}</div></div>
      <p class="hint" style="margin-top:12px">接口文档：<a href="${API_BASE}/docs" target="_blank">${API_BASE}/docs</a></p>
    </div>

    <div class="panel">
      <h2>入库之后</h2>
      <p class="hint">入库只写 ODS；看板指标来自 ADS，需要再跑加工并重新生成页面。</p>
      <div class="edge"><span class="mono">.venv/bin/python -m pipeline.real.run build --all</span></div>
      <div class="edge"><span class="mono">.venv/bin/python dashboard/render_dashboard.py</span></div>
    </div>`;
  $("#ing-preview").addEventListener("click", () => uploadExcel(true));
  $("#ing-submit").addEventListener("click", () => uploadExcel(false));
  loadBackups();
}

async function uploadExcel(dryRun) {
  const input = $("#ing-file");
  const btn = dryRun ? $("#ing-preview") : $("#ing-submit");
  const status = $("#ing-status");
  const result = $("#ing-result");
  if (!input.files.length) { status.textContent = "请先选择一个 .xlsx 文件"; return; }
  const fd = new FormData();
  fd.append("file", input.files[0]);
  const sheet = $("#ing-sheet").value;
  const params = new URLSearchParams({sheet, dry_run: dryRun ? "true" : "false"});
  btn.disabled = true;
  status.textContent = dryRun ? "预检中…" : "入库中…";
  result.innerHTML = "";
  try {
    const resp = await fetch(`${API_BASE}/ingest/upload?${params}`, { method: "POST", body: fd });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.detail || ("HTTP " + resp.status));
    if (dryRun) {
      renderPreview(data);
      status.textContent = `预检完成 · ${ms(data.duration_ms)}`;
    } else {
      renderIngested(data);
      status.textContent = `入库完成：${num(data.rows_total)} 行 · ${ms(data.duration_ms)}`;
      loadBackups();
    }
  } catch (e) {
    status.textContent = (dryRun ? "预检失败：" : "入库失败：") + e.message;
  } finally {
    btn.disabled = false;
  }
}

function renderPreview(data) {
  const rows = Object.entries(data.tables || {}).map(([name, t]) => {
    const delta = t.delta > 0 ? "+" + num(t.delta) : num(t.delta);
    return `<tr>
      <td class="mono">${esc(name)}</td>
      <td class="mono muted">${esc(t.table)}</td>
      <td class="num">${num(t.rows)}</td>
      <td class="num">${num(t.current_rows)}</td>
      <td class="num ${t.delta ? "warn-text" : ""}">${delta}</td>
      <td class="mono muted">${esc(t.dt_min || "—")} ~ ${esc(t.dt_max || "—")}</td>
    </tr>`;
  }).join("");
  const warnings = (data.warnings || []).map(w => `<li>${esc(w)}</li>`).join("");
  $("#ing-result").innerHTML = `
    <table><thead><tr><th>表</th><th>目标表</th><th class="num">解析行数</th><th class="num">当前行数</th><th class="num">差值</th><th>日期范围</th></tr></thead><tbody>${rows}</tbody></table>
    ${warnings ? `<div class="panel" style="margin-top:12px;border-color:rgba(240,180,41,.45)"><h2 style="color:var(--amber)">预检提醒</h2><ul class="hint" style="margin:6px 0 0 18px">${warnings}</ul></div>` : ""}
    <p class="hint" style="margin-top:12px">确认无误后点「确认入库」。入库会先备份当前表，再整批原子切换。</p>`;
}

function renderIngested(data) {
  const rows = Object.entries(data.tables || {}).map(([name, n]) =>
    `<tr><td class="mono">${esc(name)}</td><td class="num">${num(n)}</td></tr>`).join("");
  $("#ing-result").innerHTML = `
    <table><thead><tr><th>表</th><th class="num">入库行数</th></tr></thead><tbody>${rows}</tbody></table>
    <p class="hint" style="margin-top:12px">备份：<span class="mono">${esc(data.backup || "未备份（MySQL 模式）")}</span></p>`;
}

async function loadBackups() {
  const box = $("#ing-backups");
  if (!box) return;
  try {
    const resp = await fetch(`${API_BASE}/ingest/backups`);
    const data = await resp.json();
    const items = data.backups || [];
    if (!items.length) { box.innerHTML = '<div class="empty">暂无备份</div>'; return; }
    box.innerHTML = `<table><thead><tr><th>备份文件</th><th class="num">大小</th><th>创建时间</th><th></th></tr></thead><tbody>
      ${items.map(b => `<tr>
        <td class="mono">${esc(b.name)}</td>
        <td class="num">${(b.size_bytes / 1048576).toFixed(1)} MB</td>
        <td class="mono muted">${esc(b.created_at)}</td>
        <td><button class="restore-btn" data-backup="${esc(b.name)}">恢复</button></td>
      </tr>`).join("")}
    </tbody></table>`;
    box.querySelectorAll("button[data-backup]").forEach(btn =>
      btn.addEventListener("click", () => restoreBackup(btn.dataset.backup)));
  } catch (e) {
    box.innerHTML = `<div class="empty">加载失败：${esc(e.message)}</div>`;
  }
}

async function restoreBackup(name) {
  if (!confirm(`确认用备份 ${name} 覆盖当前 ODS 表？`)) return;
  const status = $("#ing-status");
  status.textContent = "恢复中…";
  try {
    const resp = await fetch(`${API_BASE}/ingest/restore`, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({backup: name})
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.detail || ("HTTP " + resp.status));
    status.textContent = "恢复完成：" + Object.entries(data.restored || {})
      .map(([t, n]) => `${t} ${num(n)} 行`).join("，");
    loadBackups();
  } catch (e) {
    status.textContent = "恢复失败：" + e.message;
  }
}

function agentTab() {
  $("#tab-agent").innerHTML = `
    <div class="panel">
      <h2>数据 Agent · 取数 / 运维</h2>
      <p class="hint">用自然语言问数据：质量、水位、跑批、指标、血缘。Agent 只调用只读工具；写操作仍走「数据入库」页的预检与人工确认。</p>
      <div class="ingest-form">
        <input id="agent-input" placeholder="例如：最近数据质量怎么样？" style="flex:1;min-width:260px;background:var(--surface-2);color:var(--text);border:1px solid var(--border);border-radius:6px;padding:8px 10px;font-size:13px">
        <button id="agent-send">提问</button>
      </div>
      <div class="hint" id="agent-status">等待提问。</div>
      <div id="agent-answer"></div>
      <div id="agent-trace"></div>
    </div>`;
  $("#agent-send").addEventListener("click", askAgent);
  $("#agent-input").addEventListener("keydown", e => { if (e.key === "Enter") askAgent(); });
}

async function askAgent() {
  const input = $("#agent-input");
  const message = input.value.trim();
  if (!message) return;
  const status = $("#agent-status");
  const answerBox = $("#agent-answer");
  const traceBox = $("#agent-trace");
  status.textContent = "思考中…";
  answerBox.innerHTML = "";
  traceBox.innerHTML = "";
  try {
    const resp = await fetch(`${API_BASE}/agent/chat`, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({message})
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.detail || ("HTTP " + resp.status));
    status.textContent = `trace ${data.trace_id} · mode=${data.mode}`;
    answerBox.innerHTML = `<div class="panel"><h2>回答</h2><p style="white-space:pre-wrap;line-height:1.8">${esc(data.answer)}</p></div>`;
    const rows = (data.tool_calls || []).map(s => `<tr>
      <td class="mono">${esc(s.tool)}</td>
      <td class="mono muted">${esc(JSON.stringify(s.args))}</td>
      <td class="num">${ms(s.elapsed_ms)}</td>
      <td>${s.error ? `<span class="warn-text">${esc(s.error)}</span>` : "ok"}</td>
    </tr>`).join("");
    traceBox.innerHTML = `<div class="panel"><h2>工具调用</h2><table><thead><tr><th>工具</th><th>参数</th><th class="num">耗时</th><th>状态</th></tr></thead><tbody>${rows}</tbody></table></div>`;
  } catch (e) {
    status.textContent = "提问失败：" + e.message;
  }
}

function goodsTab() {
  const g = DATA.goods || {categories: [], zones: [], summary: {}, totals: {}};
  const s = g.summary || {};
  const t = g.totals || {};
  const zoneName = {free: "江浙沪 · 包邮", standard: "常规地区", remote: "偏远地区"};
  const zoneRule = {
    free: "运费恒为 0，出现运费即 block",
    standard: "首重 6 元，续重 2 元/kg",
    remote: "首重 18 元，续重 8 元/kg，运费为 0 即 block"
  };
  const catRows = g.categories.map(r => `<tr>
    <td>${r.category === "virtual" ? "虚拟权益" : "实物商品"}</td>
    <td class="num">${num(r.order_cnt)}</td>
    <td class="num">${num(r.gmv)}</td>
    <td class="num">${num(r.freight_income)}</td>
    <td class="num">${num(r.refund_amount)}</td>
    <td class="num">${pct(r.share)}</td>
  </tr>`).join("");
  const skuRows = (g.skus || []).map(r => `<tr>
    <td>${r.category === "virtual" ? "虚拟权益" : "实物商品"}</td>
    <td class="num">${num(r.sub_cnt)}</td>
    <td class="num">${num(r.product_cnt)}</td>
  </tr>`).join("");
  const skuTopText = (g.sku_top || []).map(r => `${esc(r.sub_category)} ${num(r.product_cnt)}`).join(" · ");
  const subRows = (g.sub_categories || []).map(r => `<tr>
    <td>${esc(r.sub_category)}</td>
    <td class="num">${num(r.order_cnt)}</td>
    <td class="num">${num(r.goods_amount)}</td>
    <td class="num">${num(r.freight_income)}</td>
    <td class="num">${num(r.gmv)}</td>
    <td class="num">${num(r.refund_orders)}</td>
    <td class="num">${num(r.refund_amount)}</td>
  </tr>`).join("");
  const zoneRows = g.zones.map(r => `<tr>
    <td>${esc(zoneName[r.freight_zone] || r.freight_zone)}</td>
    <td class="mono muted">${esc(r.freight_zone)}</td>
    <td class="num">${num(r.order_cnt)}</td>
    <td class="num">${pct(r.share)}</td>
    <td class="num">${num(r.freight_income)}</td>
    <td class="num">${num(r.avg_fee)}</td>
    <td class="muted">${esc(zoneRule[r.freight_zone] || "")}</td>
  </tr>`).join("");

  $("#tab-goods").innerHTML = `
    <div class="cards">
      <div class="card ok">
        <div class="label">商城 GMV</div>
        <div class="value">¥${num(t.gmv)}</div>
        <div class="foot">权益卡卖卡收入 + 实物商品金额与运费</div>
      </div>
      <div class="card ok">
        <div class="label">运费收入</div>
        <div class="value">¥${num(t.freight_income)}</div>
        <div class="foot">江浙沪包邮，偏远地区加收</div>
      </div>
      <div class="card ok">
        <div class="label">实物订单</div>
        <div class="value">${num(t.physical_orders)}</div>
        <div class="foot">玻璃水 / 毛巾 / 手机支架 / 机油</div>
      </div>
      <div class="card ${s.rejected_redeem_cnt ? "warn" : "ok"}">
        <div class="label">权益卡核销后拒退</div>
        <div class="value">${num(s.rejected_redeem_cnt)}</div>
        <div class="foot">通过率 ${pct(s.approve_rate)} · 退款 ¥${num(s.refund_amount)}</div>
      </div>
    </div>

    <div class="panel">
      <h2>SKU 结构（107 个）</h2>
      <p class="hint">虚拟权益 4 个 SKU：免佣卡、飞涨卡、周卡、月卡；实物 103 个 SKU，覆盖清洁养护、车内用品、电子电器、安全应急、轮胎轮毂、维修保养六类汽车周边。
        卡券分天里 1.3 万个按城市/批次生成的商品 id 会归并到 4 个虚拟 SKU。</p>
      <table><thead><tr><th>品类</th><th class="num">SKU 数</th><th class="num">商品 id 数</th></tr></thead>
        <tbody>${skuRows}</tbody></table>
      <p class="hint">实物品名 Top10：${skuTopText}</p>
    </div>

    <div class="panel">
      <h2>品类结构</h2>
      <p class="hint">权益卡是虚拟商品（无物流、核销后不可退），汽车周边是实物商品（必须发货、按收货省份收运费）。
        GMV 占比按城市日算完后平均，看单日时各品类合计为 100%。</p>
      ${catRows ? `<table><thead><tr><th>品类</th><th class="num">订单</th>
        <th class="num">GMV</th><th class="num">运费收入</th><th class="num">退款金额</th>
        <th class="num">GMV占比</th></tr></thead><tbody>${catRows}</tbody></table>`
        : '<div class="empty">暂无商品数据，先执行 gen-goods</div>'}
    </div>

    <div class="panel">
      <h2>实物商品子类</h2>
      <p class="hint">运费按收货省份计算，同一子类的单均运费差异来自收货地：江浙沪包邮、偏远地区首重加价。</p>
      ${subRows ? `<table><thead><tr><th>子类</th><th class="num">订单</th>
        <th class="num">商品金额</th><th class="num">运费收入</th><th class="num">GMV</th>
        <th class="num">退款单</th><th class="num">退款金额</th></tr></thead><tbody>${subRows}</tbody></table>`
        : '<div class="empty">暂无实物商品数据</div>'}
    </div>

    <div class="panel">
      <h2>运费区分布</h2>
      <p class="hint">运费按收货省份判定，与订单归属的业务城市无关（买家可以把机油寄回老家）。
        包邮区运费必须为 0、偏远地区运费必须大于 0，两条都是 block 级质量规则。</p>
      ${zoneRows ? `<table><thead><tr><th>运费区</th><th>标识</th><th class="num">订单</th>
        <th class="num">订单占比</th><th class="num">运费收入</th><th class="num">单均运费</th>
        <th>规则</th></tr></thead><tbody>${zoneRows}</tbody></table>`
        : '<div class="empty">暂无运费数据</div>'}
    </div>

    <div class="panel">
      <h2>权益卡退款</h2>
      <p class="hint">规则：权益卡核销即消耗，核销后不可退款；未核销的申请可以全额退。</p>
      <table><thead><tr><th>指标</th><th class="num">数值</th></tr></thead><tbody>
        <tr><td>退款申请</td><td class="num">${num(s.apply_cnt)}</td></tr>
        <tr><td>审批通过</td><td class="num">${num(s.approved_cnt)}</td></tr>
        <tr><td>因已核销被拒</td><td class="num">${num(s.rejected_redeem_cnt)}</td></tr>
        <tr><td>退款金额</td><td class="num">¥${num(s.refund_amount)}</td></tr>
        <tr><td>申请金额</td><td class="num">¥${num(s.apply_amount)}</td></tr>
        <tr><td>通过率</td><td class="num">${pct(s.approve_rate)}</td></tr>
      </tbody></table>
    </div>`;
}

function renderAll() {
  overview(); goodsTab(); runs(); dq(); lineage(); ingestTab(); agentTab();
  const d = D();
  $("#subtitle").textContent = `${d.meta.title} · ${d.meta.description} · 水位 ${d.watermark || "—"} · 生成于 ${DATA.generated_at}`;
}

document.querySelectorAll("#tabs button").forEach(btn => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("#tabs button").forEach(b => b.classList.remove("active"));
    document.querySelectorAll("main section").forEach(s => s.classList.remove("active"));
    btn.classList.add("active");
    $("#tab-" + btn.dataset.tab).classList.add("active");
  });
});

renderAll();
</script>
</body>
</html>
"""


def render(output: Path | str | None = None, payload: dict | None = None) -> Path:
    data = payload if payload is not None else build_payload()
    target = Path(output) if output is not None else REPORTS_DIR / "latest.html"
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(data, ensure_ascii=False, default=str).replace("</", "<\\/")
    html = _TEMPLATE.replace("__DATA__", encoded)
    target.write_text(html, encoding="utf-8")
    (target.parent / "index.html").write_text(html, encoding="utf-8")
    return target


if __name__ == "__main__":
    path = render()
    print(f"看板已生成: {path}")

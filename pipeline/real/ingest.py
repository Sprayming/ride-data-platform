"""ODS 装载：Excel → 原始表。

策略：解析写入 staging 表 → 校验 → 整批原子切换目标表。
- preview() 只解析不写库，用于上传前核对行数与日期范围；
- 切换前默认把目标表备份到 data/backup，可用 restore() 回滚；
- 同一份 Excel 重复装载结果一致。
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path

from .. import mysql_compat
from ..db import ROOT, record_run
from . import source
from .source import as_date, as_int, num, text

SRC_SHEET = source.SHEETS

FIN_COLS = [
    "brand", "dt", "city_name", "completed_raw", "driver_cnt_raw", "driver_gmv",
    "driver_receivable", "order_qty", "avg_tr", "merchant_avg_tr", "total_tr",
    "src_sheet", "src_row", "loaded_at",
]
COUPON_COLS = [
    "dt", "brand", "city_name", "product_id", "product_name", "card_type", "card_tags",
    "creator", "sale_price", "init_stock", "scene", "driver_level",
    "sale_revenue", "platform_sale_rev", "merchant_sale_rev", "agent_sale_rev",
    "partner_sale_rev", "buyers", "buy_rate", "redeemers", "redeem_rate",
    "redeem_orders", "redeem_gmv", "city_gmv", "redeem_gmv_share",
    "city_b_subsidy_rate", "total_subsidy", "platform_subsidy", "merchant_subsidy",
    "honghu_subsidy", "agent_subsidy", "partner_subsidy", "period_gmv", "date_gmv",
    "period_subsidy_rate", "date_subsidy_rate", "date_subsidy_rate_rev", "raw_json",
    "src_sheet", "src_row", "loaded_at",
]
CAPACITY_COLS = [
    "brand", "year", "month", "period", "dt", "city_name", "supplier", "agent",
    "peak_online", "peak_valid", "peak_conv", "online_drivers",
    "first_complete_drivers", "valid_drivers", "valid_conv", "answered_drivers",
    "completed_drivers", "online_hours", "service_hours", "complete_rate",
    "avg_online_hours", "service_ratio", "avg_orders", "orders_per_hour", "income_per_hour",
    "src_sheet", "src_row", "loaded_at",
]
BILL_COLS = [
    "brand", "year", "month", "is_incremental", "dt", "city_name",
    "passenger_receivable", "driver_share", "insurance", "spring_fee",
    "dynamic_fee", "card_subsidy", "src_sheet", "src_row", "loaded_at",
]
ORDER_COLS = [
    "brand", "year", "month", "dt", "city_name", "channel", "order_type",
    "request_cnt", "no_capacity_fold_rate", "compliance_fold_rate", "matched_cnt",
    "answered_cnt", "answer_rate", "driver_cancel_cnt", "driver_cancel_rate",
    "passenger_cancel_cnt", "passenger_cancel_rate", "cs_close_cnt", "pk_success_rate",
    "deal_rate", "completed_cnt", "answer_complete_rate", "gmv", "avg_price",
    "src_sheet", "src_row", "loaded_at",
]
HOURLY_COLS = [
    "brand", "dt", "city_name", "hour", "request_cnt", "fold_rate", "matched_cnt",
    "match_rate", "answered_cnt", "answer_rate", "completed_cnt", "cancel_after_answer",
    "cancel_after_answer_rate", "deal_rate", "completed_drivers", "online_drivers",
    "serving_drivers", "load_rate", "gmv", "online_hours",
    "src_sheet", "src_row", "loaded_at",
]
COUPON_DRIVER_COLS = [
    "dt", "city_name", "brand", "driver_id", "driver_name", "driver_phone", "tsh_level",
    "product_id", "product_name", "card_start", "card_end", "card_tags", "card_type",
    "creator", "scene", "driver_level", "buy_amount", "redeem_orders", "driver_gmv",
    "online_minutes", "peak_online_minutes", "redeem_amount", "cancel_b_rate",
    "cancel_c_rate", "refund_amount", "src_sheet", "src_row", "loaded_at",
]
MARKETING_COLS = [
    "year", "month", "period", "dt", "brand", "city_name", "activity_id", "activity_name",
    "start_dt", "end_dt", "reward_template", "subsidy_type", "creator", "reviewer",
    "merchant_ratio", "agent_id", "agent_name", "agent_ratio", "scene", "driver_level",
    "predict_b_rate", "completed_orders", "gmv", "completed_users", "awarded_users",
    "award_rate", "reward_amount", "platform_subsidy", "honghu_subsidy", "merchant_subsidy",
    "agent_cost", "partner_cost", "src_sheet", "src_row", "loaded_at",
]
REVENUE_COLS = [
    "period", "weekday", "dt", "sale_start_dt", "city_name", "brand", "product_id",
    "product_name", "subsidy_type", "card_start", "card_end", "time_ranges", "card_tags",
    "card_type", "creator", "is_weekly_card", "sale_price", "init_stock", "scene",
    "driver_level", "total_sale_revenue", "platform_sale_rev", "merchant_sale_rev",
    "partner_sale_rev", "agent_sale_rev", "buyers", "buy_rate", "redeemers", "redeem_rate",
    "redeem_orders", "redeem_gmv", "total_subsidy", "platform_subsidy", "merchant_subsidy",
    "honghu_subsidy", "partner_subsidy", "period_gmv", "date_gmv", "loss_rate_src",
    "day_card_equiv", "b_subsidy", "cost_efficiency", "raw_json",
    "src_sheet", "src_row", "loaded_at",
]

TABLES = {
    "fin": ("ods_fin_completion", FIN_COLS),
    "coupon": ("ods_coupon_day", COUPON_COLS),
    "capacity": ("ods_capacity", CAPACITY_COLS),
    "bill": ("ods_bill_recon", BILL_COLS),
    "order": ("ods_order_funnel", ORDER_COLS),
    "hourly": ("ods_hourly", HOURLY_COLS),
    "coupon_driver": ("ods_coupon_driver", COUPON_DRIVER_COLS),
    "marketing": ("ods_marketing", MARKETING_COLS),
    "revenue": ("ods_card_revenue", REVENUE_COLS),
}

JOB = {
    "fin": "real_ods_fin_completion",
    "coupon": "real_ods_coupon_day",
    "capacity": "real_ods_capacity",
    "bill": "real_ods_bill_recon",
    "order": "real_ods_order_funnel",
    "hourly": "real_ods_hourly",
    "coupon_driver": "real_ods_coupon_driver",
    "marketing": "real_ods_marketing",
    "revenue": "real_ods_card_revenue",
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _stream(conn, table: str, cols: list[str], rows, chunk: int = 5000) -> int:
    sql = f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})"
    buf: list[tuple] = []
    total = 0
    for row in rows:
        buf.append(row)
        if len(buf) >= chunk:
            conn.executemany(sql, buf)
            total += len(buf)
            buf.clear()
    if buf:
        conn.executemany(sql, buf)
        total += len(buf)
    return total


def _load_fin(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "fin"):
        dt = as_date(v[1])
        city = text(v[2])
        if not dt or not city:
            continue
        yield (
            text(v[0]), dt, city, num(v[3]), num(v[4]), num(v[5]), num(v[6]),
            num(v[7]), num(v[8]), num(v[9]), num(v[10]),
            SRC_SHEET["fin"], row_no, _now(),
        )


def _load_coupon(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "coupon"):
        dt = as_date(v[3])
        city = text(v[4])
        if not dt or not city:
            continue
        raw = json.dumps([str(x) if not isinstance(x, (int, float)) else x for x in v],
                         ensure_ascii=False, default=str)
        yield (
            dt, text(v[5]), city, text(v[6]), text(v[7]), text(v[12]), text(v[11]),
            text(v[13]), num(v[14]), num(v[15]), text(v[16]), text(v[17]),
            num(v[18]), num(v[19]), num(v[20]), num(v[21]), num(v[22]),
            num(v[23]), num(v[24]), num(v[25]), num(v[26]), num(v[27]),
            num(v[28]), num(v[29]), num(v[30]), num(v[31]), num(v[32]),
            num(v[33]), num(v[34]), num(v[35]), num(v[36]), num(v[37]),
            num(v[38]), num(v[39]), num(v[40]), num(v[41]), num(v[42]),
            raw, SRC_SHEET["coupon"], row_no, _now(),
        )


def _load_capacity(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "capacity"):
        dt = as_date(v[4])
        city = text(v[5])
        if not dt or not city:
            continue
        yield (
            text(v[0]), as_int(v[1]), as_int(v[2]), text(v[3]), dt, city,
            text(v[6]), text(v[7]),
            num(v[8]), num(v[9]), num(v[10]), num(v[11]), num(v[12]),
            num(v[13]), num(v[14]), num(v[15]), num(v[16]), num(v[17]),
            num(v[18]), num(v[19]), num(v[20]), num(v[21]), num(v[22]),
            num(v[23]), num(v[24]),
            SRC_SHEET["capacity"], row_no, _now(),
        )


LOADERS = {
    "fin": _load_fin,
    "coupon": _load_coupon,
    "capacity": _load_capacity,
}


def _load_bill(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "bill"):
        dt = as_date(v[4])
        city = text(v[5])
        if not dt or not city:
            continue
        yield (
            text(v[0]), as_int(v[1]), as_int(v[2]), text(v[3]), dt, city,
            num(v[6]), num(v[7]), num(v[8]), num(v[9]), num(v[10]), num(v[11]),
            SRC_SHEET["bill"], row_no, _now(),
        )


def _load_order(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "order"):
        dt = as_date(v[3])
        city = text(v[4])
        if not dt or not city:
            continue
        yield (
            text(v[0]), as_int(v[1]), as_int(v[2]), dt, city, text(v[5]), text(v[6]),
            num(v[7]), num(v[8]), num(v[9]), num(v[10]), num(v[11]), num(v[12]),
            num(v[13]), num(v[14]), num(v[15]), num(v[16]), num(v[17]), num(v[18]),
            num(v[19]), num(v[20]), num(v[21]), num(v[22]), num(v[23]),
            SRC_SHEET["order"], row_no, _now(),
        )


def _load_hourly(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "hourly"):
        dt = as_date(v[1])
        city = text(v[2])
        if not dt or not city:
            continue
        yield (
            text(v[0]), dt, city, as_int(v[3]),
            num(v[4]), num(v[5]), num(v[6]), num(v[7]), num(v[8]), num(v[9]),
            num(v[10]), num(v[11]), num(v[12]), num(v[13]), num(v[14]), num(v[15]),
            num(v[16]), num(v[17]), num(v[18]), num(v[19]),
            SRC_SHEET["hourly"], row_no, _now(),
        )


def _load_coupon_driver(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "coupon_driver"):
        dt = as_date(v[0])
        city = text(v[1])
        if not dt or not city:
            continue
        yield (
            dt, city, text(v[2]), text(v[3]), text(v[4]), text(v[5]), text(v[6]),
            text(v[7]), text(v[8]), as_date(v[9]), as_date(v[10]), text(v[11]),
            text(v[12]), text(v[13]), text(v[14]), text(v[15]),
            num(v[16]), num(v[17]), num(v[18]), num(v[19]), num(v[20]), num(v[21]),
            num(v[22]), num(v[23]), num(v[24]),
            SRC_SHEET["coupon_driver"], row_no, _now(),
        )


def _load_marketing(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "marketing"):
        dt = as_date(v[3])
        city = text(v[5])
        if not dt or not city:
            continue
        yield (
            as_int(v[0]), as_int(v[1]), text(v[2]), dt, text(v[4]), city,
            text(v[6]), text(v[7]), as_date(v[8]), as_date(v[9]), text(v[10]), text(v[11]),
            text(v[12]), text(v[13]), num(v[14]), text(v[15]), text(v[16]), num(v[17]),
            text(v[18]), text(v[19]), num(v[20]), num(v[21]), num(v[22]), num(v[23]),
            num(v[24]), num(v[25]), num(v[26]), num(v[27]), num(v[28]), num(v[29]),
            num(v[30]), num(v[31]),
            SRC_SHEET["marketing"], row_no, _now(),
        )


def _load_revenue(wb, by_norm):
    for row_no, v in source.iter_sheet(wb, by_norm, "revenue"):
        dt = as_date(v[16])
        city = text(v[15])
        if not dt or not city:
            continue
        raw = json.dumps([str(x) if not isinstance(x, (int, float)) else x for x in v],
                         ensure_ascii=False, default=str)
        yield (
            text(v[1]), text(v[2]), dt, as_date(v[17]), city, text(v[18]),
            text(v[19]), text(v[20]), text(v[21]), as_date(v[22]), as_date(v[23]),
            text(v[24]), text(v[25]), text(v[26]), text(v[27]), text(v[12]),
            num(v[28]), num(v[29]), text(v[30]), text(v[31]),
            num(v[32]), num(v[33]), num(v[34]), num(v[35]), num(v[36]),
            num(v[37]), num(v[38]), num(v[39]), num(v[40]), num(v[41]), num(v[42]),
            num(v[43]), num(v[44]), num(v[45]), num(v[46]), num(v[47]),
            num(v[48]), num(v[49]), num(v[53]), num(v[6]), num(v[7]), num(v[8]),
            raw, SRC_SHEET["revenue"], row_no, _now(),
        )


LOADERS["bill"] = _load_bill
LOADERS["order"] = _load_order
LOADERS["hourly"] = _load_hourly
LOADERS["coupon_driver"] = _load_coupon_driver
LOADERS["marketing"] = _load_marketing
LOADERS["revenue"] = _load_revenue


BACKUP_DIR = ROOT / "data" / "backup"
BACKUP_KEEP = 10

COLS_BY_TABLE = {table: cols for table, cols in TABLES.values()}


class IngestError(Exception):
    """入库前置校验失败；消息可直接返回给用户。"""


def _names(only: str) -> list[str]:
    if only == "all":
        return list(TABLES)
    if only not in TABLES:
        raise IngestError(f"未知 sheet：{only}")
    return [only]


def _open(path: str | None):
    try:
        excel = source.resolve_excel(path)
    except SystemExit as exc:
        raise IngestError(str(exc)) from exc
    return source.open_reader(excel)


def preview(path: str | None = None, only: str = "all") -> dict[str, dict]:
    """只解析、不写库：返回每张表的行数与日期范围，供上传前核对。"""
    wb, by_norm = _open(path)
    try:
        result: dict[str, dict] = {}
        for name in _names(only):
            table, cols = TABLES[name]
            dt_idx = cols.index("dt") if "dt" in cols else None
            rows = 0
            dt_min = dt_max = None
            try:
                for row in LOADERS[name](wb, by_norm):
                    rows += 1
                    if dt_idx is not None:
                        value = row[dt_idx]
                        if value:
                            dt_min = value if dt_min is None or value < dt_min else dt_min
                            dt_max = value if dt_max is None or value > dt_max else dt_max
            except SystemExit as exc:
                raise IngestError(str(exc)) from exc
            result[name] = {
                "table": table,
                "rows": rows,
                "dt_min": dt_min,
                "dt_max": dt_max,
            }
        return result
    finally:
        wb.close()


def _prune_backups(keep: int = BACKUP_KEEP) -> None:
    if not BACKUP_DIR.exists():
        return
    files = sorted(
        BACKUP_DIR.glob("ingest_*.db"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for path in files[keep:]:
        try:
            path.unlink()
        except OSError:
            pass


def backup_tables(conn, tables: list[str]) -> str | None:
    """把目标表的当前快照写入 data/backup/ingest_<ts>.db。MySQL 暂不支持。"""
    if mysql_compat.is_mysql(conn):
        return None
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    path = BACKUP_DIR / f"ingest_{datetime.now():%Y%m%d_%H%M%S_%f}.db"
    conn.execute("ATTACH DATABASE ? AS bk", (str(path),))
    try:
        with conn:
            for table in tables:
                conn.execute(f"DROP TABLE IF EXISTS bk.{table}")
                conn.execute(f"CREATE TABLE bk.{table} AS SELECT * FROM main.{table}")
    finally:
        conn.execute("DETACH DATABASE bk")
    _prune_backups()
    return str(path)


def list_backups() -> list[dict]:
    if not BACKUP_DIR.exists():
        return []
    items = []
    for path in sorted(
        BACKUP_DIR.glob("ingest_*.db"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    ):
        stat = path.stat()
        items.append(
            {
                "name": path.name,
                "size_bytes": stat.st_size,
                "created_at": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    return items


def restore(name: str, tables: list[str] | None = None) -> dict:
    """用备份整批覆盖当前 ODS 表；仅支持 SQLite。"""
    safe = Path(name).name
    path = BACKUP_DIR / safe
    if safe != name or not safe.endswith(".db") or not path.exists():
        raise IngestError(f"备份不存在：{name}")

    from ..db import connect

    conn = connect()
    if mysql_compat.is_mysql(conn):
        conn.close()
        raise IngestError("MySQL 模式暂不支持表级恢复，请使用数据库自身备份")
    try:
        conn.execute("ATTACH DATABASE ? AS bk", (str(path),))
    except Exception as exc:
        conn.close()
        raise IngestError(f"无法打开备份：{exc}") from exc

    try:
        available = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM bk.sqlite_master WHERE type='table'"
            )
        }
        targets = list(tables) if tables else sorted(available)
        missing = [table for table in targets if table not in available]
        if missing:
            raise IngestError(f"备份中缺少表：{', '.join(missing)}")
        if not targets:
            raise IngestError("备份里没有可恢复的表")

        counts: dict[str, int] = {}
        with conn:
            for table in targets:
                cols = COLS_BY_TABLE.get(table)
                if not cols:
                    continue
                conn.execute(f"DELETE FROM main.{table}")
                conn.execute(
                    f"INSERT INTO main.{table} ({','.join(cols)})"
                    f" SELECT {','.join(cols)} FROM bk.{table}"
                )
                counts[table] = conn.execute(
                    f"SELECT COUNT(*) FROM main.{table}"
                ).fetchone()[0]
        return {"backup": safe, "restored": counts}
    finally:
        conn.execute("DETACH DATABASE bk")
        conn.close()


def run(
    path: str | None = None,
    only: str = "all",
    verbose: bool = True,
    backup: bool = True,
    allow_empty: bool = False,
) -> dict:
    """Excel → ODS。

    先写 staging 表并校验，全部通过后再一次性切换目标表：
    - 多张表在同一个切换事务里，避免 sheet=all 出现部分成功；
    - 切换前默认备份目标表，误传可用 restore() 回滚。
    """
    names = _names(only)
    wb, by_norm = _open(path)

    from ..db import connect

    conn = connect()
    staged: dict[str, str] = {}
    counts: dict[str, int] = {}
    started: dict[str, float] = {}
    backup_path: str | None = None
    try:
        # 1) 解析并写入 staging，目标表保持不动
        for name in names:
            table, cols = TABLES[name]
            staging = f"{table}__stage"
            conn.execute(f"DROP TABLE IF EXISTS {staging}")
            conn.execute(f"CREATE TABLE {staging} AS SELECT * FROM {table} WHERE 0")
            staged[name] = staging
            started[name] = time.time()
            try:
                with conn:
                    counts[name] = _stream(conn, staging, cols, LOADERS[name](wb, by_norm))
            except SystemExit as exc:
                raise IngestError(str(exc)) from exc

        # 2) 空表保护：解析到 0 行通常说明选错了文件或 sheet
        empty = [TABLES[name][0] for name in names if counts[name] == 0]
        if empty and not allow_empty:
            raise IngestError(
                "以下表解析到 0 行，已中止入库（确认无误可加 allow_empty=true）："
                + ", ".join(empty)
            )

        # 3) 切换前备份
        if backup:
            backup_path = backup_tables(conn, [TABLES[name][0] for name in names])

        # 4) 整批原子切换
        with conn:
            for name in names:
                table, cols = TABLES[name]
                staging = staged[name]
                conn.execute(f"DELETE FROM {table}")
                conn.execute(
                    f"INSERT INTO {table} ({','.join(cols)})"
                    f" SELECT {','.join(cols)} FROM {staging}"
                )
                conn.execute(f"DROP TABLE {staging}")
                staged.pop(name, None)
                record_run(
                    conn, JOB[name], "ODS", table, "ALL", "full",
                    counts[name], counts[name],
                    int((time.time() - started[name]) * 1000),
                )
                if verbose:
                    print(f"  {table:22s} {counts[name]:>9,} 行")
    except Exception:
        for staging in staged.values():
            try:
                conn.execute(f"DROP TABLE IF EXISTS {staging}")
            except Exception:
                pass
        raise
    finally:
        conn.close()
        wb.close()

    return {"tables": counts, "backup": backup_path}

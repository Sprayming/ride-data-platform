"""ODS 层装载：把上游落地文件装进原始表。

幂等策略：按 dt 分区覆盖（DELETE 后 INSERT），同一事务提交。
维表按主键 UPSERT（全量快照）。
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path

from .db import ROOT, connect

LANDING = ROOT / "data" / "landing"

JOB_DIM = "ods_load_dim"
JOB_FACT = "ods_load_fact"

FACT_TABLES = {
    "orders": {
        "table": "ods_order",
        "columns": [
            "order_id", "city_id", "driver_id", "passenger_id", "coupon_id",
            "order_status", "order_amount", "discount_amount", "pay_amount",
            "created_ts", "finished_ts", "cancel_reason", "updated_ts", "dt",
        ],
    },
    "coupons": {
        "table": "ods_coupon",
        "columns": [
            "coupon_id", "city_id", "coupon_type", "face_value", "issued_ts", "used_ts",
            "used_order_id", "status", "updated_ts", "dt",
        ],
    },
    "events": {
        "table": "ods_event",
        "columns": [
            "event_id", "event_type", "order_id", "driver_id", "city_id",
            "ts", "payload", "dt",
        ],
    },
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _record_run(conn, job_id, layer, table, dt, run_type, rows_in, rows_out, ms) -> None:
    run_key = f"{job_id}:{dt}:{run_type}"
    conn.execute(
        """
        INSERT INTO meta_job_run
            (job_id, layer, table_name, dt, run_type, status, rows_in, rows_out,
             duration_ms, started_at, finished_at, run_key)
        VALUES (?, ?, ?, ?, ?, 'success', ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_key) DO UPDATE SET
            status = 'success', rows_in = excluded.rows_in, rows_out = excluded.rows_out,
            duration_ms = excluded.duration_ms, finished_at = excluded.finished_at
        """,
        (job_id, layer, table, dt, run_type, rows_in, rows_out, ms,
         datetime.now().strftime("%Y-%m-%d %H:%M:%S"), _now(), run_key),
    )


def load_dimensions(conn) -> None:
    """城市 + 司机维表，全量 UPSERT。"""
    started = _now()
    t0 = time.time()

    cities_path = LANDING / "cities.json"
    city_rows = json.loads(cities_path.read_text(encoding="utf-8")) if cities_path.exists() else []

    driver_rows = []
    drivers_path = LANDING / "drivers.jsonl"
    if drivers_path.exists():
        with drivers_path.open(encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    driver_rows.append(json.loads(line))

    loaded_at = _now()
    conn.executemany(
        """
        INSERT INTO ods_city (city_id, city_name, region, tier, loaded_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(city_id) DO UPDATE SET
            city_name = excluded.city_name, region = excluded.region,
            tier = excluded.tier, loaded_at = excluded.loaded_at
        """,
        [(r["city_id"], r["city_name"], r["region"], r["tier"], loaded_at) for r in city_rows],
    )
    conn.executemany(
        """
        INSERT INTO ods_driver
            (driver_id, city_id, driver_level, register_ts, status, updated_ts, loaded_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(driver_id) DO UPDATE SET
            city_id = excluded.city_id, driver_level = excluded.driver_level,
            register_ts = excluded.register_ts, status = excluded.status,
            updated_ts = excluded.updated_ts, loaded_at = excluded.loaded_at
        """,
        [
            (r["driver_id"], r["city_id"], r["driver_level"], r["register_ts"],
             r["status"], r["updated_ts"], loaded_at)
            for r in driver_rows
        ],
    )

    ms = int((time.time() - t0) * 1000)
    _record_run(conn, JOB_DIM, "ODS", "ods_city,ods_driver", "ALL", "full",
                len(city_rows) + len(driver_rows), len(city_rows) + len(driver_rows), ms)
    print(f"  维表: 城市 {len(city_rows)} 行, 司机 {len(driver_rows)} 行  ({started})")


def load_day(conn, dt: str) -> tuple[int, int]:
    """装载单日事实数据，先删后插保证幂等。"""
    t0 = time.time()
    total_in = total_out = 0

    for kind, spec in FACT_TABLES.items():
        path = LANDING / kind / f"dt={dt}" / f"{kind}.jsonl"
        if not path.exists():
            continue
        rows = []
        with path.open(encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))

        table = spec["table"]
        cols = spec["columns"]
        conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
        if rows:
            placeholders = ",".join("?" * len(cols))
            conn.executemany(
                f"INSERT INTO {table} ({','.join(cols)}) VALUES ({placeholders})",
                [tuple(r.get(c) for c in cols) for r in rows],
            )
        total_in += len(rows)
        total_out += len(rows)

    # 水位：记录已装载的最大分区
    conn.execute(
        """
        INSERT INTO meta_watermark (source_table, last_dt, updated_at)
        VALUES ('landing', ?, ?)
        ON CONFLICT(source_table) DO UPDATE SET
            last_dt = CASE WHEN excluded.last_dt > last_dt THEN excluded.last_dt ELSE last_dt END,
            updated_at = excluded.updated_at
        """,
        (dt, _now()),
    )

    ms = int((time.time() - t0) * 1000)
    _record_run(conn, JOB_FACT, "ODS", "ods_order,ods_coupon,ods_event", dt, "incr",
                total_in, total_out, ms)
    return total_in, total_out


def load_range(start: str | None, end: str | None) -> None:
    """按区间装载。默认取 landing 下所有存在的分区。"""
    if start and end:
        from datetime import date, timedelta

        s, e = date.fromisoformat(start), date.fromisoformat(end)
        dts = []
        cur = s
        while cur <= e:
            dts.append(cur.isoformat())
            cur += timedelta(days=1)
    else:
        dts = sorted(
            p.name.split("=", 1)[1]
            for p in (LANDING / "orders").glob("dt=*")
        )

    if not dts:
        print("  没有可装载的分区，请先运行 datagen/generate.py")
        return

    conn = connect()
    try:
        with conn:
            load_dimensions(conn)
        for i, dt in enumerate(dts, 1):
            with conn:
                rows_in, _ = load_day(conn, dt)
            print(f"  [{i}/{len(dts)}] {dt}  装载 {rows_in:,} 行")
    finally:
        conn.close()


def show_stats() -> None:
    conn = connect()
    try:
        print("\n=== ODS 表行数 ===")
        for table in ("ods_city", "ods_driver", "ods_order", "ods_coupon", "ods_event"):
            n = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"  {table:12s} {n:>10,}")
        print("\n=== 跑批记录 ===")
        for row in conn.execute(
            "SELECT job_id, dt, status, rows_in, duration_ms FROM meta_job_run ORDER BY run_id DESC LIMIT 5"
        ):
            print(f"  {row['job_id']:16s} {row['dt']:12s} {row['status']:8s} "
                  f"rows={row['rows_in']:>8,} {row['duration_ms']}ms")
        print("\n=== 脏数据抽样（用于后续质量门禁验证）===")
        checks = [
            ("重复订单", "SELECT COUNT(*) FROM (SELECT order_id FROM ods_order GROUP BY order_id HAVING COUNT(*)>1)"),
            ("负金额", "SELECT COUNT(*) FROM ods_order WHERE pay_amount < 0"),
            ("实付>订单金额", "SELECT COUNT(*) FROM ods_order WHERE pay_amount > order_amount"),
            ("非法状态", "SELECT COUNT(*) FROM ods_order WHERE order_status NOT IN ('completed','cancelled','refunded','created')"),
            ("完成单缺完成时间", "SELECT COUNT(*) FROM ods_order WHERE order_status='completed' AND finished_ts IS NULL"),
            ("取消单有实付", "SELECT COUNT(*) FROM ods_order WHERE order_status='cancelled' AND pay_amount > 0"),
            ("司机不在维表", "SELECT COUNT(*) FROM ods_order o LEFT JOIN ods_driver d ON o.driver_id=d.driver_id WHERE d.driver_id IS NULL"),
            ("券重复核销", "SELECT COUNT(*) FROM (SELECT coupon_id FROM ods_coupon WHERE used_ts IS NOT NULL GROUP BY coupon_id HAVING COUNT(*)>1)"),
        ]
        for name, sql in checks:
            n = conn.execute(sql).fetchone()[0]
            print(f"  {name:16s} {n:>8,}")
    finally:
        conn.close()

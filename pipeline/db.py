"""SQLite 连接与建表。

分两层：
- ODS 原始层：只增不改，允许重复（脏数据要能在 ODS 里看到，DWD 才去重）
- 元数据层：跑批记录、水位、质量结果、血缘
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from . import mysql_compat

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT / "data" / "ride_platform.db"

DDL = [
    # ---------------- ODS 原始层 ----------------
    # 维表：城市
    """
    CREATE TABLE IF NOT EXISTS ods_city (
        city_id   TEXT PRIMARY KEY,
        city_name TEXT NOT NULL,
        region    TEXT,
        tier      INTEGER,
        loaded_at TEXT
    )
    """,
    # 维表：司机
    """
    CREATE TABLE IF NOT EXISTS ods_driver (
        driver_id   TEXT PRIMARY KEY,
        city_id     TEXT,
        driver_level TEXT,
        register_ts TEXT,
        status      TEXT,
        updated_ts  TEXT,
        loaded_at   TEXT
    )
    """,
    # 事实：订单（无唯一约束，允许重复，便于暴露上游重复灌数）
    """
    CREATE TABLE IF NOT EXISTS ods_order (
        load_id         INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id        TEXT,
        city_id         TEXT,
        driver_id       TEXT,
        passenger_id    TEXT,
        coupon_id       TEXT,
        order_status    TEXT,
        order_amount    REAL,
        discount_amount REAL,
        pay_amount      REAL,
        created_ts      TEXT,
        finished_ts     TEXT,
        cancel_reason   TEXT,
        updated_ts      TEXT,
        dt              TEXT NOT NULL,
        loaded_at       TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_order_dt ON ods_order(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_order_city ON ods_order(city_id, dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_order_driver ON ods_order(driver_id, dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_order_oid ON ods_order(order_id)",
    # 事实：券实例（允许同券多行，便于暴露重复核销）
    """
    CREATE TABLE IF NOT EXISTS ods_coupon (
        load_id        INTEGER PRIMARY KEY AUTOINCREMENT,
        coupon_id      TEXT,
        city_id        TEXT,
        coupon_type    TEXT,
        face_value     REAL,
        issued_ts      TEXT,
        used_ts        TEXT,
        used_order_id  TEXT,
        status         TEXT,
        updated_ts     TEXT,
        dt             TEXT NOT NULL,
        loaded_at      TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_coupon_dt ON ods_coupon(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_coupon_cid ON ods_coupon(coupon_id)",
    # 事实：埋点事件
    """
    CREATE TABLE IF NOT EXISTS ods_event (
        load_id    INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id   TEXT,
        event_type TEXT,
        order_id   TEXT,
        driver_id  TEXT,
        city_id    TEXT,
        ts         TEXT,
        payload    TEXT,
        dt         TEXT NOT NULL,
        loaded_at  TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_event_dt ON ods_event(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_event_oid ON ods_event(order_id)",

    # ---------------- DWD 明细层 ----------------
    """
    CREATE TABLE IF NOT EXISTS dwd_order_detail (
        order_id        TEXT PRIMARY KEY,
        dt              TEXT NOT NULL,
        city_id         TEXT,
        city_name       TEXT,
        region          TEXT,
        driver_id       TEXT,
        driver_level    TEXT,
        passenger_id    TEXT,
        coupon_id       TEXT,
        coupon_type     TEXT,
        order_status    TEXT,
        order_amount    REAL,
        discount_amount REAL,
        pay_amount      REAL,
        created_ts      TEXT,
        finished_ts     TEXT,
        cancel_reason   TEXT,
        updated_ts      TEXT,
        is_completed    INTEGER,
        is_cancelled    INTEGER,
        is_refunded     INTEGER,
        is_valid        INTEGER
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_order_dt ON dwd_order_detail(dt)",
    "CREATE INDEX IF NOT EXISTS idx_dwd_order_city ON dwd_order_detail(city_id, dt)",
    "CREATE INDEX IF NOT EXISTS idx_dwd_order_driver ON dwd_order_detail(driver_id, dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_coupon_usage (
        coupon_id     TEXT PRIMARY KEY,
        dt            TEXT NOT NULL,
        city_id       TEXT,
        coupon_type   TEXT,
        face_value    REAL,
        issued_ts     TEXT,
        used_ts       TEXT,
        used_order_id TEXT,
        status        TEXT,
        is_used       INTEGER
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_coupon_dt ON dwd_coupon_usage(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_driver_dim (
        driver_id    TEXT PRIMARY KEY,
        city_id      TEXT,
        driver_level TEXT,
        register_ts  TEXT,
        status       TEXT
    )
    """,

    # ---------------- DWS 汇总层 ----------------
    """
    CREATE TABLE IF NOT EXISTS dws_city_day (
        dt              TEXT NOT NULL,
        city_id         TEXT NOT NULL,
        city_name       TEXT,
        completed_orders INTEGER,
        cancelled_orders INTEGER,
        refunded_orders  INTEGER,
        gmv              REAL,
        active_drivers   INTEGER,
        coupon_issued    INTEGER,
        coupon_used      INTEGER,
        PRIMARY KEY (dt, city_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dws_driver_day (
        dt               TEXT NOT NULL,
        driver_id        TEXT NOT NULL,
        city_id          TEXT,
        driver_level     TEXT,
        completed_orders INTEGER,
        gmv              REAL,
        avg_trip_minutes REAL,
        PRIMARY KEY (dt, driver_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dws_coupon_day (
        dt              TEXT NOT NULL,
        coupon_type     TEXT NOT NULL,
        issued          INTEGER,
        used            INTEGER,
        face_value_total REAL,
        used_face_total  REAL,
        PRIMARY KEY (dt, coupon_type)
    )
    """,

    # ---------------- ADS 应用层 ----------------
    """
    CREATE TABLE IF NOT EXISTS ads_city_day_metric (
        dt              TEXT NOT NULL,
        city_id         TEXT NOT NULL,
        city_name       TEXT,
        gmv             REAL,
        order_count     INTEGER,
        cancelled_orders INTEGER,
        avg_order_amount REAL,
        cancel_rate     REAL,
        active_drivers  INTEGER,
        coupon_issued   INTEGER,
        coupon_used     INTEGER,
        redemption_rate REAL,
        PRIMARY KEY (dt, city_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_driver_day_metric (
        dt               TEXT NOT NULL,
        driver_id        TEXT NOT NULL,
        city_id          TEXT,
        city_name        TEXT,
        driver_level     TEXT,
        order_count      INTEGER,
        gmv              REAL,
        avg_order_amount REAL,
        PRIMARY KEY (dt, driver_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_coupon_day_metric (
        dt              TEXT NOT NULL,
        coupon_type     TEXT NOT NULL,
        coupon_issued   INTEGER,
        coupon_used     INTEGER,
        redemption_rate REAL,
        used_face_total REAL,
        PRIMARY KEY (dt, coupon_type)
    )
    """,

    # ---------------- 元数据层 ----------------
    """
    CREATE TABLE IF NOT EXISTS meta_job_run (
        run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id      TEXT NOT NULL,
        layer       TEXT,
        table_name  TEXT,
        dt          TEXT,
        run_type    TEXT,
        status      TEXT,
        rows_in     INTEGER,
        rows_out    INTEGER,
        duration_ms INTEGER,
        started_at  TEXT,
        finished_at TEXT,
        run_key     TEXT UNIQUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta_watermark (
        source_table TEXT PRIMARY KEY,
        last_dt      TEXT,
        updated_at   TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta_dq_result (
        check_id     INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name   TEXT,
        dt           TEXT,
        rule_code    TEXT,
        severity     TEXT,
        passed       INTEGER,
        metric_value REAL,
        threshold    TEXT,
        detail       TEXT,
        created_at   TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta_lineage_edge (
        edge_id          INTEGER PRIMARY KEY AUTOINCREMENT,
        upstream_table   TEXT,
        downstream_table TEXT,
        job_id           TEXT,
        transform_desc   TEXT,
        created_at       TEXT,
        UNIQUE(upstream_table, downstream_table, job_id)
    )
    """,
]


def now() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def connect(db_path: str | Path | None = None):
    cfg = mysql_compat.mysql_config_from_env()
    if cfg and db_path is None:
        return mysql_compat.connect_mysql(cfg)

    path = Path(db_path) if db_path else DEFAULT_DB
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def record_run(conn, job_id, layer, table, dt, run_type, rows_in, rows_out, ms, status="success"):
    run_key = f"{job_id}:{dt}:{run_type}"
    if mysql_compat.is_mysql(conn):
        conn.execute(
            """
            INSERT INTO meta_job_run
                (job_id, layer, table_name, dt, run_type, status, rows_in, rows_out,
                 duration_ms, started_at, finished_at, run_key)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                status = VALUES(status), rows_in = VALUES(rows_in),
                rows_out = VALUES(rows_out), duration_ms = VALUES(duration_ms),
                finished_at = VALUES(finished_at)
            """,
            (job_id, layer, table, dt, run_type, status, rows_in, rows_out, ms,
             now(), now(), run_key),
        )
        return
    conn.execute(
        """
        INSERT INTO meta_job_run
            (job_id, layer, table_name, dt, run_type, status, rows_in, rows_out,
             duration_ms, started_at, finished_at, run_key)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_key) DO UPDATE SET
            status = excluded.status, rows_in = excluded.rows_in,
            rows_out = excluded.rows_out, duration_ms = excluded.duration_ms,
            finished_at = excluded.finished_at
        """,
        (job_id, layer, table, dt, run_type, status, rows_in, rows_out, ms,
         now(), now(), run_key),
    )


def init_db(db_path: str | Path | None = None):
    cfg = mysql_compat.mysql_config_from_env()
    if cfg and db_path is None:
        conn = mysql_compat.connect_mysql(cfg)
        try:
            from .real.schema import DDL as REAL_DDL
            from pymysql.err import OperationalError

            for stmt in DDL + REAL_DDL:
                mysql_stmt = mysql_compat.to_mysql_ddl(stmt)
                try:
                    conn.execute(mysql_stmt)
                except OperationalError as exc:
                    # 1061 索引已存在 / 1050 表已存在
                    if exc.args and exc.args[0] in (1050, 1061):
                        continue
                    raise
            conn.commit()
        finally:
            conn.close()
        return f"mysql://{cfg['host']}:{cfg['port']}/{cfg['database']}"

    path = Path(db_path) if db_path else DEFAULT_DB
    conn = connect(path)
    try:
        # 真实数据层的表与合成链路共用同一个库，DDL 分开维护
        from .real.schema import DDL as REAL_DDL

        with conn:
            for stmt in DDL + REAL_DDL:
                conn.execute(stmt)
    finally:
        conn.close()
    return path

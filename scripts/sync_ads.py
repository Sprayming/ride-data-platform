"""把真实 ADS 指标映射成 ride-nl2sql-java 需要的三张宽表并同步。

真实 ADS 的字段与问数项目的历史语义模型不同（表名、完成单字段、券口径），
这里先在中台库里重建适配表，再整体拷到目标库，保证问数侧字段稳定。

用法：
    python scripts/sync_ads.py                       # 同步到默认 SQLite 路径
    python scripts/sync_ads.py --target /path/x.db
    RIDE_DB_URL=mysql://... python scripts/sync_ads.py --mysql   # 同步到 MySQL

注意：SQLite 模式下 ride 项目的库是打进 Docker 镜像的，同步后需要重新 build 才生效；
MySQL 模式下问数服务直接读 MySQL，无需重新打包数据文件。
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline.mysql_compat import connect_mysql, mysql_config_from_env, to_mysql_ddl

SOURCE = ROOT / "data" / "ride_platform.db"
DEFAULT_TARGET = ROOT.parent / "ride-nl2sql-java" / "data" / "ride_hailing.db"

TABLES = [
    "ads_city_day_metric",
    "ads_driver_day_metric",
    "ads_coupon_day_metric",
]

# 真实 ADS → 问数宽表的字段映射。取消量为应答后司机取消 + 乘客取消。
ADAPTER_SQL = [
    "DROP TABLE IF EXISTS ads_city_day_metric",
    """
    CREATE TABLE ads_city_day_metric (
        dt                  TEXT NOT NULL,
        brand               TEXT,
        city_name           TEXT NOT NULL,
        gmv                 REAL,
        order_count         REAL,
        cancelled_orders    REAL,
        avg_order_amount    REAL,
        active_drivers      REAL,
        coupon_issued       REAL,
        coupon_used         REAL,
        coupon_redeem_orders REAL,
        coupon_sale_revenue REAL,
        coupon_subsidy      REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    INSERT INTO ads_city_day_metric
    SELECT
        f.dt, f.brand, f.city_name,
        ROUND(f.gmv, 2),
        ROUND(f.completed_orders, 2),
        ROUND(COALESCE(o.driver_cancel_cnt, 0) + COALESCE(o.passenger_cancel_cnt, 0), 2),
        CASE WHEN f.completed_orders > 0
             THEN ROUND(f.gmv * 1.0 / f.completed_orders, 2) END,
        ROUND(f.completed_drivers, 2),
        ROUND(f.coupon_buyers, 2),
        ROUND(f.coupon_redeemers, 2),
        ROUND(f.coupon_redeem_orders, 2),
        ROUND(f.coupon_sale_revenue, 2),
        ROUND(f.coupon_subsidy, 2)
    FROM ads_city_day f
    LEFT JOIN ads_order_funnel_day o
           ON o.dt = f.dt AND o.brand = f.brand AND o.city_name = f.city_name
    """,

    "DROP TABLE IF EXISTS ads_driver_day_metric",
    """
    CREATE TABLE ads_driver_day_metric (
        dt              TEXT NOT NULL,
        driver_id       TEXT NOT NULL,
        city_id         TEXT,
        city_name       TEXT,
        driver_level    TEXT,
        tsh_level       TEXT,
        order_count     REAL,
        gmv             REAL,
        avg_order_amount REAL,
        coupon_cnt      REAL,
        buy_amount      REAL,
        refund_amount   REAL,
        online_hours    REAL,
        PRIMARY KEY (dt, driver_id)
    )
    """,
    """
    INSERT INTO ads_driver_day_metric
    SELECT
        dt, driver_id, city_name, city_name,
        tsh_level, tsh_level,
        ROUND(redeem_orders, 2),
        ROUND(redeem_gmv, 2),
        CASE WHEN redeem_orders > 0
             THEN ROUND(redeem_gmv * 1.0 / redeem_orders, 2) END,
        ROUND(coupon_cnt, 2),
        ROUND(buy_amount, 2),
        ROUND(refund_amount, 2),
        ROUND(online_hours, 2)
    FROM ads_coupon_driver_day
    """,

    "DROP TABLE IF EXISTS ads_coupon_day_metric",
    """
    CREATE TABLE ads_coupon_day_metric (
        dt              TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        coupon_type     TEXT NOT NULL,
        coupon_issued   REAL,
        coupon_used     REAL,
        redeem_orders   REAL,
        sale_revenue    REAL,
        subsidy         REAL,
        PRIMARY KEY (dt, city_name, coupon_type)
    )
    """,
    """
    INSERT INTO ads_coupon_day_metric
    SELECT dt, city_name, coupon_type,
           ROUND(SUM(buyers), 2),
           ROUND(SUM(redeemers), 2),
           ROUND(SUM(redeem_orders), 2),
           ROUND(SUM(sale_revenue), 2),
           ROUND(SUM(total_subsidy), 2)
    FROM (
        SELECT *,
            CASE
                WHEN card_type LIKE '%multi_day%' THEN '多日卡'
                WHEN card_type LIKE '%month%' THEN '月卡'
                WHEN card_type LIKE '%time_range%' THEN '单日时段卡'
                WHEN card_type LIKE '%single_day%' THEN '单日卡'
                ELSE '其他'
            END AS coupon_type
        FROM dwd_coupon_day
        WHERE is_valid = 1
    )
    GROUP BY dt, city_name, coupon_type
    """,
]


def build(src: sqlite3.Connection) -> None:
    """在源库里重建三张适配表。"""
    with src:
        for sql in ADAPTER_SQL:
            src.execute(sql)
    for table in TABLES:
        n = src.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(f"  适配 {table:24s} {n:>8,} 行")


def sync(target: Path) -> None:
    if not SOURCE.exists():
        raise SystemExit(f"源库不存在: {SOURCE}")
    if not target.exists():
        raise SystemExit(f"目标库不存在: {target}")

    src = sqlite3.connect(SOURCE)
    build(src)
    dst = sqlite3.connect(target)
    try:
        for table in TABLES:
            ddl = src.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()
            if not ddl:
                raise SystemExit(f"源库缺少表: {table}")
            columns = [row[1] for row in src.execute(f"PRAGMA table_info({table})")]
            rows = src.execute(f"SELECT * FROM {table}").fetchall()

            with dst:
                dst.execute(f"DROP TABLE IF EXISTS {table}")
                dst.execute(ddl[0])
                placeholders = ",".join("?" * len(columns))
                dst.executemany(
                    f"INSERT INTO {table} VALUES ({placeholders})", rows
                )
            print(f"  同步 {table:24s} {len(rows):>8,} 行")
    finally:
        src.close()
        dst.close()
    print(f"已同步到 {target}")


def sync_mysql() -> None:
    """把三张适配宽表同步到 MySQL（RIDE_DB_URL）。"""
    cfg = mysql_config_from_env()
    if not cfg:
        raise SystemExit("请先设置 RIDE_DB_URL，例如 mysql://root:ride123456@127.0.0.1:3306/ride_platform")
    if not SOURCE.exists():
        raise SystemExit(f"源库不存在: {SOURCE}")

    src = sqlite3.connect(SOURCE)
    build(src)
    dst = connect_mysql(cfg)
    try:
        for table in TABLES:
            ddl = src.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()
            if not ddl:
                raise SystemExit(f"源库缺少表: {table}")
            columns = [row[1] for row in src.execute(f"PRAGMA table_info({table})")]
            dst.execute(f"DROP TABLE IF EXISTS {table}")
            dst.execute(to_mysql_ddl(ddl[0]))
            placeholders = ",".join("?" * len(columns))
            insert = f"INSERT INTO {table} VALUES ({placeholders})"
            n = 0
            batch = []
            for row in src.execute(f"SELECT * FROM {table}"):
                batch.append(tuple(row))
                if len(batch) >= 2000:
                    dst.executemany(insert, batch)
                    n += len(batch)
                    batch.clear()
            if batch:
                dst.executemany(insert, batch)
                n += len(batch)
            dst.commit()
            print(f"  同步 {table:24s} {n:>8,} 行")
    finally:
        src.close()
        dst.close()
    print(f"已同步到 MySQL {cfg['host']}:{cfg['port']}/{cfg['database']}")


def main() -> None:
    parser = argparse.ArgumentParser(description="同步真实 ADS 宽表到 ride-nl2sql-java")
    parser.add_argument("--target", default=str(DEFAULT_TARGET))
    parser.add_argument("--mysql", action="store_true", help="同步到 RIDE_DB_URL 指向的 MySQL")
    args = parser.parse_args()
    if args.mysql:
        sync_mysql()
    else:
        sync(Path(args.target))


if __name__ == "__main__":
    main()

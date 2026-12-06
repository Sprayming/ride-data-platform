"""把现有 SQLite 数据平台整库搬到 MySQL。

用法：
    export RIDE_DB_URL='mysql://root:ride123456@127.0.0.1:3306/ride_platform'
    python scripts/migrate_sqlite_to_mysql.py

只迁移真实链路与元数据表（ods_/dwd_/dws_/ads_/meta_），不动 Excel 原件。
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline.db import connect, init_db  # noqa: E402
from pipeline.mysql_compat import is_mysql, mysql_config_from_env  # noqa: E402

SQLITE_PATH = ROOT / "data" / "ride_platform.db"
PREFIXES = ("ods_", "dwd_", "dws_", "ads_", "meta_")
# 旧合成链路表不进入 MySQL（真实链路与单元测试仍用 SQLite）
LEGACY = {
    "ods_city", "ods_driver", "ods_order", "ods_coupon", "ods_event",
    "dwd_order_detail", "dwd_coupon_usage", "dwd_driver_dim",
    "dws_city_day", "dws_driver_day", "dws_coupon_day",
    "ads_city_day_metric", "ads_driver_day_metric", "ads_coupon_day_metric",
}
CHUNK = 2000


def main() -> None:
    if not mysql_config_from_env():
        raise SystemExit("请先设置 RIDE_DB_URL 或 MYSQL_HOST 系列环境变量")
    if not SQLITE_PATH.is_file():
        raise SystemExit(f"找不到 SQLite 库: {SQLITE_PATH}")

    print(f"初始化 MySQL: {init_db()}")
    src = sqlite3.connect(SQLITE_PATH)
    src.row_factory = sqlite3.Row
    dst = connect()
    if not is_mysql(dst):
        raise SystemExit("当前连接不是 MySQL，请检查 RIDE_DB_URL")

    tables = [
        r[0] for r in src.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )
        if r[0].startswith(PREFIXES) and r[0] not in LEGACY
    ]
    dst_tables = {
        r[0] for r in dst.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()"
        )
    }

    total = 0
    for table in tables:
        if table not in dst_tables:
            print(f"  跳过 {table}: MySQL 无同名表")
            continue
        cols = [r[1] for r in src.execute(f"PRAGMA table_info({table})")]
        col_sql = ",".join(f"`{c}`" for c in cols)
        placeholders = ",".join(["%s"] * len(cols))
        dst.execute(f"TRUNCATE TABLE `{table}`")

        n = 0
        batch: list[tuple] = []
        for row in src.execute(f"SELECT {col_sql} FROM {table}"):
            batch.append(tuple(row))
            if len(batch) >= CHUNK:
                dst.executemany(
                    f"INSERT INTO `{table}` ({col_sql}) VALUES ({placeholders})", batch
                )
                n += len(batch)
                batch.clear()
        if batch:
            dst.executemany(
                f"INSERT INTO `{table}` ({col_sql}) VALUES ({placeholders})", batch
            )
            n += len(batch)
        dst.commit()
        total += n
        print(f"  {table:32s} {n:>9,} 行")

    dst.close()
    src.close()
    print(f"完成，共迁移 {total:,} 行")


if __name__ == "__main__":
    main()

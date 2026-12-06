"""DWD 明细层：去重、补维度、派生标记位。

口径要点：
- 同一 order_id 多条时，保留 updated_ts 最新的一条（视为订单最新状态）
- 状态非法 / 完成无完成时间 / 取消有实付 / 负金额 / 实付大于订单金额
  等脏数据保留在表里，打 is_valid = 0 标记（行级隔离），
  ADS 只消费 is_valid=1 的行；分区是否阻断由 dq.py 判定
"""

from __future__ import annotations

import time

from .db import connect, record_run

JOB = "dwd_build_dt"

SQL_ORDER = """
INSERT INTO dwd_order_detail (
    order_id, dt, city_id, city_name, region, driver_id, driver_level,
    passenger_id, coupon_id, coupon_type, order_status, order_amount,
    discount_amount, pay_amount, created_ts, finished_ts, cancel_reason,
    updated_ts, is_completed, is_cancelled, is_refunded, is_valid
)
WITH dedup AS (
    SELECT o.*,
           ROW_NUMBER() OVER (
               PARTITION BY o.order_id ORDER BY o.updated_ts DESC, o.load_id DESC
           ) AS rn
    FROM ods_order o
    WHERE o.dt = ?
)
SELECT
    o.order_id, o.dt, o.city_id, c.city_name, c.region,
    o.driver_id, d.driver_level, o.passenger_id, o.coupon_id, cp.coupon_type,
    o.order_status, o.order_amount, o.discount_amount, o.pay_amount,
    o.created_ts, o.finished_ts, o.cancel_reason, o.updated_ts,
    CASE WHEN o.order_status = 'completed' THEN 1 ELSE 0 END,
    CASE WHEN o.order_status = 'cancelled' THEN 1 ELSE 0 END,
    CASE WHEN o.order_status = 'refunded'  THEN 1 ELSE 0 END,
    CASE WHEN o.order_status IN ('completed', 'cancelled', 'refunded', 'created')
          AND COALESCE(o.pay_amount, 0) >= 0
          AND COALESCE(o.pay_amount, 0) <= COALESCE(o.order_amount, 0)
          AND (o.order_status <> 'completed' OR o.finished_ts IS NOT NULL)
          AND NOT (o.order_status = 'cancelled' AND COALESCE(o.pay_amount, 0) > 0)
         THEN 1 ELSE 0 END
FROM dedup o
LEFT JOIN ods_city   c  ON c.city_id = o.city_id
LEFT JOIN ods_driver d  ON d.driver_id = o.driver_id
LEFT JOIN (
    SELECT coupon_id, MIN(coupon_type) AS coupon_type
    FROM ods_coupon GROUP BY coupon_id
) cp ON cp.coupon_id = o.coupon_id
WHERE o.rn = 1
"""

SQL_COUPON = """
INSERT INTO dwd_coupon_usage (
    coupon_id, dt, city_id, coupon_type, face_value, issued_ts,
    used_ts, used_order_id, status, is_used
)
WITH dedup AS (
    SELECT c.*,
           ROW_NUMBER() OVER (
               PARTITION BY c.coupon_id ORDER BY c.updated_ts DESC, c.load_id DESC
           ) AS rn
    FROM ods_coupon c
    WHERE c.dt = ?
)
SELECT coupon_id, dt, city_id, coupon_type, face_value, issued_ts,
       used_ts, used_order_id, status,
       CASE WHEN used_ts IS NOT NULL THEN 1 ELSE 0 END
FROM dedup
WHERE rn = 1
"""

SQL_DRIVER_DIM = """
INSERT OR REPLACE INTO dwd_driver_dim (driver_id, city_id, driver_level, register_ts, status)
SELECT driver_id, city_id, driver_level, register_ts, status FROM ods_driver
"""


def run_dt(conn, dt: str) -> int:
    t0 = time.time()

    conn.execute("DELETE FROM dwd_order_detail WHERE dt = ?", (dt,))
    conn.execute(SQL_ORDER, (dt,))
    orders = conn.execute(
        "SELECT COUNT(*) FROM dwd_order_detail WHERE dt = ?", (dt,)
    ).fetchone()[0]

    conn.execute("DELETE FROM dwd_coupon_usage WHERE dt = ?", (dt,))
    conn.execute(SQL_COUPON, (dt,))
    coupons = conn.execute(
        "SELECT COUNT(*) FROM dwd_coupon_usage WHERE dt = ?", (dt,)
    ).fetchone()[0]

    conn.execute(SQL_DRIVER_DIM)
    drivers = conn.execute("SELECT COUNT(*) FROM dwd_driver_dim").fetchone()[0]

    ms = int((time.time() - t0) * 1000)
    record_run(conn, JOB, "DWD", "dwd_order_detail,dwd_coupon_usage,dwd_driver_dim",
               dt, "incr", orders + coupons + drivers, orders + coupons + drivers, ms)
    return orders


def build_dimension() -> None:
    conn = connect()
    try:
        with conn:
            conn.execute(SQL_DRIVER_DIM)
        print(f"  dwd_driver_dim: {conn.execute('SELECT COUNT(*) FROM dwd_driver_dim').fetchone()[0]} 行")
    finally:
        conn.close()

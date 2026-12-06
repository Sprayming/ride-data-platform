"""DWS 汇总层：按城市 / 司机 / 券类型三个主题做日汇总。

只消费 is_valid = 1 的订单；退款单不进 gmv，也不进取消率分母。
"""

from __future__ import annotations

import time

from .db import record_run

JOB = "dws_build_dt"

SQL_CITY = """
INSERT INTO dws_city_day (
    dt, city_id, city_name, completed_orders, cancelled_orders,
    refunded_orders, gmv, active_drivers, coupon_issued, coupon_used
)
WITH o AS (
    SELECT dt, city_id, city_name,
           SUM(is_completed)     AS completed_orders,
           SUM(is_cancelled)     AS cancelled_orders,
           SUM(is_refunded)      AS refunded_orders,
           ROUND(SUM(CASE WHEN is_completed = 1 THEN pay_amount ELSE 0 END), 2) AS gmv,
           COUNT(DISTINCT CASE WHEN is_completed = 1 THEN driver_id END)        AS active_drivers
    FROM dwd_order_detail
    WHERE dt = ? AND is_valid = 1
    GROUP BY dt, city_id, city_name
),
cp AS (
    SELECT dt, city_id, COUNT(*) AS coupon_issued, SUM(is_used) AS coupon_used
    FROM dwd_coupon_usage
    WHERE dt = ?
    GROUP BY dt, city_id
)
SELECT o.dt, o.city_id, o.city_name,
       o.completed_orders, o.cancelled_orders, o.refunded_orders,
       o.gmv, o.active_drivers,
       COALESCE(cp.coupon_issued, 0), COALESCE(cp.coupon_used, 0)
FROM o
LEFT JOIN cp ON cp.dt = o.dt AND cp.city_id = o.city_id
"""

SQL_DRIVER = """
INSERT INTO dws_driver_day (
    dt, driver_id, city_id, driver_level, completed_orders, gmv, avg_trip_minutes
)
SELECT dt, driver_id, city_id, MAX(driver_level),
       SUM(is_completed) AS completed_orders,
       ROUND(SUM(CASE WHEN is_completed = 1 THEN pay_amount ELSE 0 END), 2) AS gmv,
       ROUND(AVG(CASE WHEN is_completed = 1
                      THEN (julianday(finished_ts) - julianday(created_ts)) * 1440 END), 1)
FROM dwd_order_detail
WHERE dt = ? AND is_valid = 1
GROUP BY dt, driver_id, city_id
"""

SQL_COUPON = """
INSERT INTO dws_coupon_day (
    dt, coupon_type, issued, used, face_value_total, used_face_total
)
SELECT dt, coupon_type,
       COUNT(*) AS issued,
       SUM(is_used) AS used,
       ROUND(SUM(face_value), 2),
       ROUND(SUM(CASE WHEN is_used = 1 THEN face_value ELSE 0 END), 2)
FROM dwd_coupon_usage
WHERE dt = ?
GROUP BY dt, coupon_type
"""


def run_dt(conn, dt: str) -> int:
    t0 = time.time()

    conn.execute("DELETE FROM dws_city_day WHERE dt = ?", (dt,))
    conn.execute(SQL_CITY, (dt, dt))
    city_rows = conn.execute("SELECT COUNT(*) FROM dws_city_day WHERE dt = ?", (dt,)).fetchone()[0]

    conn.execute("DELETE FROM dws_driver_day WHERE dt = ?", (dt,))
    conn.execute(SQL_DRIVER, (dt,))
    driver_rows = conn.execute(
        "SELECT COUNT(*) FROM dws_driver_day WHERE dt = ?", (dt,)
    ).fetchone()[0]

    conn.execute("DELETE FROM dws_coupon_day WHERE dt = ?", (dt,))
    conn.execute(SQL_COUPON, (dt,))
    coupon_rows = conn.execute(
        "SELECT COUNT(*) FROM dws_coupon_day WHERE dt = ?", (dt,)
    ).fetchone()[0]

    total = city_rows + driver_rows + coupon_rows
    ms = int((time.time() - t0) * 1000)
    record_run(conn, JOB, "DWS", "dws_city_day,dws_driver_day,dws_coupon_day",
               dt, "incr", total, total, ms)
    return total

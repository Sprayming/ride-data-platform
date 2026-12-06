"""ADS 应用层：把 DWS 落成指标宽表，供 NL2SQL / Agent 直接查询。

指标口径（与 DESIGN.md 第五节一致）：
- gmv            成交额 = 完成单实付之和（不含取消、不含退款）
- order_count    完成订单数
- avg_order_amount = gmv / order_count（分母 0 → NULL）
- cancel_rate    取消率 = 取消单 / (完成单 + 取消单)，退款单不计入
- active_drivers 当日有完成单的司机数
- coupon_issued / coupon_used / redemption_rate
"""

from __future__ import annotations

import time

from .db import record_run

JOB = "ads_build_dt"

SQL_CITY = """
INSERT INTO ads_city_day_metric (
    dt, city_id, city_name, gmv, order_count, cancelled_orders, avg_order_amount,
    cancel_rate, active_drivers, coupon_issued, coupon_used, redemption_rate
)
SELECT dt, city_id, city_name, gmv, completed_orders, cancelled_orders,
       CASE WHEN completed_orders > 0
            THEN ROUND(gmv * 1.0 / completed_orders, 2) END,
       CASE WHEN completed_orders + cancelled_orders > 0
            THEN ROUND(cancelled_orders * 1.0 / (completed_orders + cancelled_orders), 4) END,
       active_drivers, coupon_issued, coupon_used,
       CASE WHEN coupon_issued > 0
            THEN ROUND(coupon_used * 1.0 / coupon_issued, 4) END
FROM dws_city_day
WHERE dt = ?
"""

SQL_DRIVER = """
INSERT INTO ads_driver_day_metric (
    dt, driver_id, city_id, city_name, driver_level, order_count, gmv, avg_order_amount
)
SELECT d.dt, d.driver_id, d.city_id, c.city_name, d.driver_level, d.completed_orders, d.gmv,
       CASE WHEN d.completed_orders > 0
            THEN ROUND(d.gmv * 1.0 / d.completed_orders, 2) END
FROM dws_driver_day d
LEFT JOIN ods_city c ON c.city_id = d.city_id
WHERE d.dt = ?
"""

SQL_COUPON = """
INSERT INTO ads_coupon_day_metric (
    dt, coupon_type, coupon_issued, coupon_used, redemption_rate, used_face_total
)
SELECT dt, coupon_type, issued, used,
       CASE WHEN issued > 0 THEN ROUND(used * 1.0 / issued, 4) END,
       used_face_total
FROM dws_coupon_day
WHERE dt = ?
"""


def run_dt(conn, dt: str) -> int:
    t0 = time.time()

    conn.execute("DELETE FROM ads_city_day_metric WHERE dt = ?", (dt,))
    conn.execute(SQL_CITY, (dt,))
    city_rows = conn.execute(
        "SELECT COUNT(*) FROM ads_city_day_metric WHERE dt = ?", (dt,)
    ).fetchone()[0]

    conn.execute("DELETE FROM ads_driver_day_metric WHERE dt = ?", (dt,))
    conn.execute(SQL_DRIVER, (dt,))
    driver_rows = conn.execute(
        "SELECT COUNT(*) FROM ads_driver_day_metric WHERE dt = ?", (dt,)
    ).fetchone()[0]

    conn.execute("DELETE FROM ads_coupon_day_metric WHERE dt = ?", (dt,))
    conn.execute(SQL_COUPON, (dt,))
    coupon_rows = conn.execute(
        "SELECT COUNT(*) FROM ads_coupon_day_metric WHERE dt = ?", (dt,)
    ).fetchone()[0]

    total = city_rows + driver_rows + coupon_rows
    ms = int((time.time() - t0) * 1000)
    record_run(conn, JOB, "ADS", "ads_city_day_metric,ads_driver_day_metric,ads_coupon_day_metric",
               dt, "incr", total, total, ms)
    return total

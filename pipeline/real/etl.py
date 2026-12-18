"""真实数据分层加工：DWD → DWS → ADS。

按 dt 分区处理，每层先删后插，可重复跑。
DWD 只做清洗与口径判定；口径计算只出现在 DWS 与 ADS。
"""

from __future__ import annotations

import time

from ..db import record_run
from . import lineage

JOB_DWD = "real_dwd_build_dt"
JOB_DWS = "real_dws_build_dt"
JOB_ADS = "real_ads_build_dt"
JOB_GOODS = "real_goods_build_dt"

# ---------------- DWD ----------------

SQL_DWD_FIN = """
INSERT INTO dwd_fin_completion (
    src_load_id, brand, city_name, dt, completed_orders, driver_gmv,
    driver_receivable, platform_take, avg_price, tr_rate,
    completed_drivers_raw, online_drivers_raw, is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt,
    COALESCE(order_qty, 0),
    COALESCE(driver_gmv, 0),
    COALESCE(driver_receivable, 0),
    COALESCE(driver_gmv, 0) - COALESCE(driver_receivable, 0),
    CASE WHEN COALESCE(order_qty, 0) > 0
         THEN ROUND(COALESCE(driver_gmv, 0) * 1.0 / order_qty, 4) END,
    CASE WHEN COALESCE(driver_gmv, 0) > 0
         THEN ROUND((COALESCE(driver_gmv, 0) - COALESCE(driver_receivable, 0)) * 1.0 / driver_gmv, 6) END,
    completed_raw, driver_cnt_raw,
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(order_qty, 0) < 0 THEN 'NEG_ORDER_QTY'
            WHEN COALESCE(driver_gmv, 0) < 0 THEN 'NEG_GMV'
            ELSE NULL
        END AS reason
    FROM ods_fin_completion
    WHERE dt = ?
) AS t
"""

SQL_DWD_COUPON = """
INSERT INTO dwd_coupon_day (
    src_load_id, brand, city_name, dt, product_id, product_name, card_type, card_tags,
    buyers, redeemers, redeem_orders, redeem_gmv, city_gmv, sale_revenue, total_subsidy,
    redeem_rate, redeem_share, is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt, product_id, product_name, card_type, card_tags,
    COALESCE(buyers, 0), COALESCE(redeemers, 0), COALESCE(redeem_orders, 0),
    COALESCE(redeem_gmv, 0), COALESCE(city_gmv, 0),
    COALESCE(sale_revenue, 0), COALESCE(total_subsidy, 0),
    CASE WHEN COALESCE(buyers, 0) > 0
         THEN ROUND(COALESCE(redeemers, 0) * 1.0 / buyers, 4) END,
    CASE WHEN COALESCE(city_gmv, 0) > 0
         THEN ROUND(COALESCE(redeem_gmv, 0) * 1.0 / city_gmv, 6) END,
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(buyers, 0) < 0 OR COALESCE(redeemers, 0) < 0 THEN 'NEG_PEOPLE'
            WHEN COALESCE(redeem_orders, 0) < 0 THEN 'NEG_REDEEM_ORDERS'
            WHEN COALESCE(sale_revenue, 0) < 0 OR COALESCE(total_subsidy, 0) < 0 THEN 'NEG_AMOUNT'
            ELSE NULL
        END AS reason
    FROM ods_coupon_day
    WHERE dt = ?
) AS t
"""

SQL_DWD_CAPACITY = """
INSERT INTO dwd_capacity_day (
    src_load_id, brand, city_name, dt, supplier, agent,
    peak_online, peak_valid, online_drivers, valid_drivers, completed_drivers,
    online_hours, service_hours, avg_orders, is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt, supplier, agent,
    COALESCE(peak_online, 0), COALESCE(peak_valid, 0), COALESCE(online_drivers, 0),
    COALESCE(valid_drivers, 0), COALESCE(completed_drivers, 0),
    COALESCE(online_hours, 0), COALESCE(service_hours, 0), avg_orders,
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(online_drivers, 0) < 0 OR COALESCE(valid_drivers, 0) < 0
                 OR COALESCE(completed_drivers, 0) < 0 THEN 'NEG_DRIVER'
            WHEN COALESCE(online_hours, 0) < 0 OR COALESCE(service_hours, 0) < 0 THEN 'NEG_HOURS'
            ELSE NULL
        END AS reason
    FROM ods_capacity
    WHERE dt = ?
) AS t
"""

SQL_DWD_BILL = """
INSERT INTO dwd_bill_recon (
    src_load_id, brand, city_name, dt, is_incremental, passenger_receivable,
    spring_fee, dynamic_fee, net_revenue, driver_share, insurance, card_subsidy,
    is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt, is_incremental,
    COALESCE(passenger_receivable, 0), COALESCE(spring_fee, 0), COALESCE(dynamic_fee, 0),
    COALESCE(passenger_receivable, 0) - COALESCE(spring_fee, 0) - COALESCE(dynamic_fee, 0),
    COALESCE(driver_share, 0), COALESCE(insurance, 0), COALESCE(card_subsidy, 0),
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(passenger_receivable, 0) < 0 THEN 'NEG_RECEIVABLE'
            WHEN COALESCE(driver_share, 0) < 0 THEN 'NEG_DRIVER_SHARE'
            ELSE NULL
        END AS reason
    FROM ods_bill_recon
    WHERE dt = ?
) AS t
"""

SQL_DWD_ORDER = """
INSERT INTO dwd_order_funnel (
    src_load_id, brand, city_name, dt, channel, request_cnt, matched_cnt,
    answered_cnt, completed_cnt, driver_cancel_cnt, passenger_cancel_cnt,
    cs_close_cnt, gmv, avg_price, is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt, channel,
    COALESCE(request_cnt, 0), COALESCE(matched_cnt, 0),
    COALESCE(answered_cnt, 0), COALESCE(completed_cnt, 0),
    COALESCE(driver_cancel_cnt, 0), COALESCE(passenger_cancel_cnt, 0),
    COALESCE(cs_close_cnt, 0), COALESCE(gmv, 0),
    CASE WHEN COALESCE(completed_cnt, 0) > 0
         THEN ROUND(COALESCE(gmv, 0) * 1.0 / completed_cnt, 4) END,
    CASE WHEN reason = 'NEG_CNT' THEN 0 ELSE 1 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(request_cnt, 0) < 0 OR COALESCE(completed_cnt, 0) < 0 THEN 'NEG_CNT'
            WHEN COALESCE(completed_cnt, 0) > COALESCE(answered_cnt, 0) * 1.02 THEN 'COMPLETED_GT_ANSWERED'
            WHEN COALESCE(answered_cnt, 0) > COALESCE(request_cnt, 0) * 1.02 THEN 'ANSWERED_GT_REQUEST'
            ELSE NULL
        END AS reason
    FROM ods_order_funnel
    WHERE dt = ?
) AS t
"""

SQL_DWD_HOURLY = """
INSERT INTO dwd_hourly (
    src_load_id, brand, city_name, dt, hour, request_cnt, matched_cnt, answered_cnt,
    completed_cnt, cancel_after_answer, gmv, online_drivers, serving_drivers,
    online_hours, is_valid, invalid_reason
)
SELECT
    load_id, brand, city_name, dt, hour,
    COALESCE(request_cnt, 0), COALESCE(matched_cnt, 0), COALESCE(answered_cnt, 0),
    COALESCE(completed_cnt, 0), COALESCE(cancel_after_answer, 0), COALESCE(gmv, 0),
    COALESCE(online_drivers, 0), COALESCE(serving_drivers, 0), COALESCE(online_hours, 0),
    CASE WHEN reason IN ('BAD_HOUR', 'NEG_VALUE') THEN 0 ELSE 1 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN hour IS NULL OR hour < 0 OR hour > 23 THEN 'BAD_HOUR'
            WHEN COALESCE(completed_cnt, 0) < 0 OR COALESCE(gmv, 0) < 0 THEN 'NEG_VALUE'
            WHEN COALESCE(completed_cnt, 0) > COALESCE(answered_cnt, 0) * 1.02 THEN 'COMPLETED_GT_ANSWERED'
            ELSE NULL
        END AS reason
    FROM ods_hourly
    WHERE dt = ?
) AS t
"""

SQL_DWD_COUPON_DRIVER = """
INSERT INTO dwd_coupon_driver (
    src_load_id, dt, city_name, brand, driver_id, driver_level, tsh_level,
    buy_amount, redeem_orders, driver_gmv, redeem_amount, refund_amount,
    online_minutes, peak_online_minutes, is_valid, invalid_reason
)
SELECT
    load_id, dt, city_name, brand, driver_id, driver_level, tsh_level,
    COALESCE(buy_amount, 0), COALESCE(redeem_orders, 0), COALESCE(driver_gmv, 0),
    COALESCE(redeem_amount, 0), COALESCE(refund_amount, 0),
    COALESCE(online_minutes, 0), COALESCE(peak_online_minutes, 0),
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(buy_amount, 0) < 0 OR COALESCE(redeem_amount, 0) < 0
                 OR COALESCE(refund_amount, 0) < 0 THEN 'NEG_AMOUNT'
            WHEN COALESCE(redeem_orders, 0) < 0 THEN 'NEG_ORDERS'
            ELSE NULL
        END AS reason
    FROM ods_coupon_driver
    WHERE dt = ?
) AS t
"""

SQL_DWD_MARKETING = """
INSERT INTO dwd_marketing (
    src_load_id, dt, brand, city_name, activity_id, subsidy_type, completed_orders,
    gmv, awarded_users, reward_amount, platform_subsidy, merchant_subsidy,
    agent_cost, partner_cost, is_valid, invalid_reason
)
SELECT
    load_id, dt, brand, city_name, activity_id, subsidy_type,
    COALESCE(completed_orders, 0), COALESCE(gmv, 0), COALESCE(awarded_users, 0),
    COALESCE(reward_amount, 0), COALESCE(platform_subsidy, 0), COALESCE(merchant_subsidy, 0),
    COALESCE(agent_cost, 0), COALESCE(partner_cost, 0),
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(reward_amount, 0) < 0 OR COALESCE(platform_subsidy, 0) < 0
                 OR COALESCE(merchant_subsidy, 0) < 0 THEN 'NEG_SUBSIDY'
            WHEN COALESCE(gmv, 0) < 0 OR COALESCE(completed_orders, 0) < 0 THEN 'NEG_GMV'
            ELSE NULL
        END AS reason
    FROM ods_marketing
    WHERE dt = ?
) AS t
"""

SQL_DWD_CARD_REV = """
INSERT INTO dwd_card_revenue (
    src_load_id, dt, city_name, brand, product_id, subsidy_type, card_type,
    is_weekly_card, sale_revenue, platform_sale_rev, merchant_sale_rev,
    partner_sale_rev, agent_sale_rev, subsidy, net_revenue, buyers, redeemers,
    redeem_orders, redeem_gmv, is_valid, invalid_reason
)
SELECT
    load_id, dt, city_name, brand, product_id, subsidy_type, card_type, is_weekly_card,
    COALESCE(total_sale_revenue, 0), COALESCE(platform_sale_rev, 0),
    COALESCE(merchant_sale_rev, 0), COALESCE(partner_sale_rev, 0),
    COALESCE(agent_sale_rev, 0), COALESCE(total_subsidy, 0),
    COALESCE(total_sale_revenue, 0) - COALESCE(total_subsidy, 0),
    COALESCE(buyers, 0), COALESCE(redeemers, 0), COALESCE(redeem_orders, 0),
    COALESCE(redeem_gmv, 0),
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(total_sale_revenue, 0) < 0 OR COALESCE(total_subsidy, 0) < 0 THEN 'NEG_AMOUNT'
            WHEN COALESCE(redeem_orders, 0) < 0 THEN 'NEG_ORDERS'
            ELSE NULL
        END AS reason
    FROM ods_card_revenue
    WHERE dt = ?
) AS t
"""

SQL_DWD_DRIVER_ASM = """
INSERT INTO dwd_driver_assessment (
    src_load_id, dt, driver_id, driver_name, city_name, supplier, agent,
    completed_orders, paid_orders, gmv, driver_receivable, platform_take, avg_price,
    online_hours, answered_orders, driver_cancel_cnt, passenger_cancel_cnt,
    cs_cancel_cnt, completion_rate, is_valid, invalid_reason
)
SELECT load_id, dt, driver_id, driver_name, city_name, supplier, agent,
       COALESCE(completed_orders, 0), COALESCE(paid_orders, 0),
       COALESCE(passenger_payable, 0), COALESCE(driver_receivable, 0),
       COALESCE(passenger_payable, 0) - COALESCE(driver_receivable, 0),
       CASE WHEN COALESCE(completed_orders, 0) > 0
            THEN ROUND(COALESCE(passenger_payable, 0) * 1.0 / completed_orders, 4) END,
       COALESCE(online_hours, 0), COALESCE(answered_orders, 0),
       COALESCE(driver_cancel_after_accept, 0),
       COALESCE(passenger_cancel_after_accept, 0),
       COALESCE(cs_cancel_after_accept, 0),
       CASE WHEN COALESCE(answered_orders, 0) > 0
            THEN ROUND(COALESCE(completed_orders, 0) * 1.0 / answered_orders, 6) END,
       CASE WHEN reason IS NULL THEN 1 ELSE 0 END, reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(completed_orders, 0) < 0 THEN 'NEG_ORDERS'
            WHEN COALESCE(passenger_payable, 0) < 0 THEN 'NEG_GMV'
            WHEN COALESCE(driver_receivable, 0) < 0 THEN 'NEG_RECEIVABLE'
            WHEN COALESCE(online_hours, 0) < 0 THEN 'NEG_HOURS'
            ELSE NULL
        END AS reason
    FROM ods_driver_assessment
    WHERE dt = ?
) AS t
"""

# ---------------- DWS ----------------
SQL_DWS_FIN = """
INSERT INTO dws_fin_city_day (
    dt, brand, city_name, completed_orders, gmv, driver_receivable, platform_take,
    avg_price, tr_rate, batch_cnt, completed_drivers_raw, online_drivers_raw
)
SELECT dt, brand, city_name,
       ROUND(SUM(completed_orders), 2),
       ROUND(SUM(driver_gmv), 2),
       ROUND(SUM(driver_receivable), 2),
       ROUND(SUM(platform_take), 2),
       CASE WHEN SUM(completed_orders) > 0
            THEN ROUND(SUM(driver_gmv) * 1.0 / SUM(completed_orders), 4) END,
       CASE WHEN SUM(driver_gmv) > 0
            THEN ROUND(SUM(platform_take) * 1.0 / SUM(driver_gmv), 6) END,
       COUNT(*),
       ROUND(SUM(COALESCE(completed_drivers_raw, 0)), 2),
       ROUND(SUM(COALESCE(online_drivers_raw, 0)), 2)
FROM dwd_fin_completion
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_COUPON = """
INSERT INTO dws_coupon_city_day (
    dt, brand, city_name, product_cnt, buyers, redeemers, redeem_orders, redeem_gmv,
    city_gmv, sale_revenue, total_subsidy, redeem_rate, redeem_share
)
SELECT dt, brand, city_name,
       COUNT(DISTINCT product_id),
       ROUND(SUM(buyers), 2),
       ROUND(SUM(redeemers), 2),
       ROUND(SUM(redeem_orders), 2),
       ROUND(SUM(redeem_gmv), 2),
       ROUND(MAX(city_gmv), 2),
       ROUND(SUM(sale_revenue), 2),
       ROUND(SUM(total_subsidy), 2),
       CASE WHEN SUM(buyers) > 0 THEN ROUND(SUM(redeemers) * 1.0 / SUM(buyers), 4) END,
       CASE WHEN MAX(city_gmv) > 0 THEN ROUND(SUM(redeem_gmv) * 1.0 / MAX(city_gmv), 6) END
FROM dwd_coupon_day
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_CAPACITY = """
INSERT INTO dws_capacity_city_day (
    dt, brand, city_name, supplier_cnt, online_drivers, valid_drivers,
    completed_drivers, peak_online, online_hours, service_hours
)
SELECT dt, brand, city_name,
       COUNT(DISTINCT supplier),
       ROUND(SUM(online_drivers), 2),
       ROUND(SUM(valid_drivers), 2),
       ROUND(SUM(completed_drivers), 2),
       ROUND(SUM(peak_online), 2),
       ROUND(SUM(online_hours), 2),
       ROUND(SUM(service_hours), 2)
FROM dwd_capacity_day
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_BILL = """
INSERT INTO dws_bill_city_day (
    dt, brand, city_name, passenger_receivable, spring_fee, dynamic_fee,
    net_revenue, driver_share, insurance, card_subsidy, batch_cnt
)
SELECT dt, brand, city_name,
       ROUND(SUM(passenger_receivable), 2),
       ROUND(SUM(spring_fee), 2),
       ROUND(SUM(dynamic_fee), 2),
       ROUND(SUM(net_revenue), 2),
       ROUND(SUM(driver_share), 2),
       ROUND(SUM(insurance), 2),
       ROUND(SUM(card_subsidy), 2),
       COUNT(*)
FROM dwd_bill_recon
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_ORDER = """
INSERT INTO dws_order_city_day (
    dt, brand, city_name, request_cnt, matched_cnt, answered_cnt, completed_cnt,
    driver_cancel_cnt, passenger_cancel_cnt, cs_close_cnt,
    gmv, answer_rate, deal_rate, complete_rate, cancel_rate
)
SELECT dt, brand, city_name,
       ROUND(SUM(request_cnt), 2),
       ROUND(SUM(matched_cnt), 2),
       ROUND(SUM(answered_cnt), 2),
       ROUND(SUM(completed_cnt), 2),
       ROUND(SUM(driver_cancel_cnt), 2),
       ROUND(SUM(passenger_cancel_cnt), 2),
       ROUND(SUM(cs_close_cnt), 2),
       ROUND(SUM(gmv), 2),
       CASE WHEN SUM(request_cnt) > 0 THEN ROUND(SUM(answered_cnt) * 1.0 / SUM(request_cnt), 6) END,
       CASE WHEN SUM(request_cnt) > 0 THEN ROUND(SUM(completed_cnt) * 1.0 / SUM(request_cnt), 6) END,
       CASE WHEN SUM(answered_cnt) > 0 THEN ROUND(SUM(completed_cnt) * 1.0 / SUM(answered_cnt), 6) END,
       CASE WHEN SUM(completed_cnt) + SUM(driver_cancel_cnt) + SUM(passenger_cancel_cnt) > 0
            THEN ROUND((SUM(driver_cancel_cnt) + SUM(passenger_cancel_cnt)) * 1.0
                       / (SUM(completed_cnt) + SUM(driver_cancel_cnt) + SUM(passenger_cancel_cnt)), 6) END
FROM dwd_order_funnel
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_HOURLY = """
INSERT INTO dws_hourly_city_day (
    dt, brand, city_name, request_cnt, completed_cnt, gmv, online_hours, peak_completed
)
SELECT dt, brand, city_name,
       ROUND(SUM(request_cnt), 2),
       ROUND(SUM(completed_cnt), 2),
       ROUND(SUM(gmv), 2),
       ROUND(SUM(online_hours), 2),
       ROUND(MAX(completed_cnt), 2)
FROM dwd_hourly
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_DRIVER = """
INSERT INTO dws_coupon_driver_day (
    dt, brand, city_name, driver_id, driver_level, tsh_level, coupon_cnt,
    buy_amount, redeem_orders, redeem_gmv, redeem_amount, refund_amount,
    online_minutes, peak_online_minutes
)
SELECT dt, brand, city_name, driver_id,
       MAX(driver_level), MAX(tsh_level),
       COUNT(*),
       ROUND(SUM(buy_amount), 2),
       ROUND(SUM(redeem_orders), 2),
       ROUND(SUM(driver_gmv), 2),
       ROUND(SUM(redeem_amount), 2),
       ROUND(SUM(refund_amount), 2),
       ROUND(SUM(online_minutes), 2),
       ROUND(SUM(peak_online_minutes), 2)
FROM dwd_coupon_driver
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name, driver_id
"""

SQL_DWS_MARKETING = """
INSERT INTO dws_marketing_city_day (
    dt, brand, city_name, activity_cnt, completed_orders, gmv, awarded_users,
    reward_amount, platform_subsidy, merchant_subsidy, agent_cost, partner_cost
)
SELECT dt, brand, city_name,
       COUNT(DISTINCT activity_id),
       ROUND(SUM(completed_orders), 2),
       ROUND(SUM(gmv), 2),
       ROUND(SUM(awarded_users), 2),
       ROUND(SUM(reward_amount), 2),
       ROUND(SUM(platform_subsidy), 2),
       ROUND(SUM(merchant_subsidy), 2),
       ROUND(SUM(agent_cost), 2),
       ROUND(SUM(partner_cost), 2)
FROM dwd_marketing
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_CARD_REV = """
INSERT INTO dws_card_revenue_city_day (
    dt, brand, city_name, product_cnt, batch_cnt, sale_revenue, platform_sale_rev,
    merchant_sale_rev, partner_sale_rev, agent_sale_rev, subsidy, net_revenue,
    buyers, redeemers, redeem_orders, redeem_gmv, net_margin
)
SELECT dt, brand, city_name,
       COUNT(DISTINCT product_id),
       COUNT(*),
       ROUND(SUM(sale_revenue), 2),
       ROUND(SUM(platform_sale_rev), 2),
       ROUND(SUM(merchant_sale_rev), 2),
       ROUND(SUM(partner_sale_rev), 2),
       ROUND(SUM(agent_sale_rev), 2),
       ROUND(SUM(subsidy), 2),
       ROUND(SUM(net_revenue), 2),
       ROUND(SUM(buyers), 2),
       ROUND(SUM(redeemers), 2),
       ROUND(SUM(redeem_orders), 2),
       ROUND(SUM(redeem_gmv), 2),
       CASE WHEN SUM(sale_revenue) > 0
            THEN ROUND(SUM(net_revenue) * 1.0 / SUM(sale_revenue), 6) END
FROM dwd_card_revenue
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_DWS_DRIVER_ASM = """
INSERT INTO dws_driver_assessment_city_day (
    dt, city_name, active_drivers, completed_drivers, completed_orders,
    gmv, driver_receivable, platform_take, online_hours, avg_price,
    avg_orders_per_driver
)
SELECT dt, city_name,
       COUNT(DISTINCT driver_id),
       SUM(CASE WHEN completed_orders > 0 THEN 1 ELSE 0 END),
       SUM(completed_orders),
       ROUND(SUM(gmv), 2),
       ROUND(SUM(driver_receivable), 2),
       ROUND(SUM(platform_take), 2),
       ROUND(SUM(online_hours), 2),
       CASE WHEN SUM(completed_orders) > 0
            THEN ROUND(SUM(gmv) * 1.0 / SUM(completed_orders), 4) END,
       CASE WHEN COUNT(DISTINCT driver_id) > 0
            THEN ROUND(SUM(completed_orders) * 1.0 / COUNT(DISTINCT driver_id), 2) END
FROM dwd_driver_assessment
WHERE dt = ? AND is_valid = 1
GROUP BY dt, city_name
"""

# ---------------- ADS ----------------

SQL_ADS_DAY = """
INSERT INTO ads_city_day (
    dt, brand, city_name, completed_orders, gmv, driver_receivable, platform_take,
    avg_price, tr_rate, completed_drivers_raw, online_drivers_raw,
    online_drivers, valid_drivers, completed_drivers, online_hours,
    coupon_buyers, coupon_redeemers, coupon_redeem_orders, coupon_redeem_gmv,
    coupon_sale_revenue, coupon_subsidy, coupon_redeem_rate, coupon_redeem_share
)
WITH k AS (
    SELECT dt, brand, city_name FROM dws_fin_city_day WHERE dt = ?
    UNION SELECT dt, brand, city_name FROM dws_coupon_city_day WHERE dt = ?
    UNION SELECT dt, brand, city_name FROM dws_capacity_city_day WHERE dt = ?
)
SELECT k.dt, k.brand, k.city_name,
       f.completed_orders, f.gmv, f.driver_receivable, f.platform_take,
       f.avg_price, f.tr_rate, f.completed_drivers_raw, f.online_drivers_raw,
       c.online_drivers, c.valid_drivers, c.completed_drivers, c.online_hours,
       cp.buyers, cp.redeemers, cp.redeem_orders, cp.redeem_gmv,
       cp.sale_revenue, cp.total_subsidy,
       CASE WHEN cp.buyers > 0 THEN ROUND(cp.redeemers * 1.0 / cp.buyers, 4) END,
       CASE WHEN f.gmv > 0 THEN ROUND(cp.redeem_gmv * 1.0 / f.gmv, 6) END
FROM k
LEFT JOIN dws_fin_city_day f
       ON f.dt = k.dt AND f.brand = k.brand AND f.city_name = k.city_name
LEFT JOIN dws_capacity_city_day c
       ON c.dt = k.dt AND c.brand = k.brand AND c.city_name = k.city_name
LEFT JOIN dws_coupon_city_day cp
       ON cp.dt = k.dt AND cp.brand = k.brand AND cp.city_name = k.city_name
"""

SQL_ADS_BILL = """
INSERT INTO ads_bill_city_day (
    dt, brand, city_name, passenger_receivable, net_revenue, driver_share,
    insurance, spring_fee, dynamic_fee, card_subsidy, driver_share_rate
)
SELECT dt, brand, city_name, passenger_receivable, net_revenue, driver_share,
       insurance, spring_fee, dynamic_fee, card_subsidy,
       CASE WHEN net_revenue > 0 THEN ROUND(driver_share * 1.0 / net_revenue, 6) END
FROM dws_bill_city_day
WHERE dt = ?
"""

SQL_ADS_FUNNEL = """
INSERT INTO ads_order_funnel_day (
    dt, brand, city_name, request_cnt, matched_cnt, answered_cnt, completed_cnt,
    driver_cancel_cnt, passenger_cancel_cnt, cs_close_cnt,
    gmv, answer_rate, deal_rate, complete_rate, cancel_rate, avg_price
)
SELECT dt, brand, city_name, request_cnt, matched_cnt, answered_cnt, completed_cnt,
       driver_cancel_cnt, passenger_cancel_cnt, cs_close_cnt,
       gmv, answer_rate, deal_rate, complete_rate, cancel_rate,
       CASE WHEN completed_cnt > 0 THEN ROUND(gmv * 1.0 / completed_cnt, 4) END
FROM dws_order_city_day
WHERE dt = ?
"""

SQL_ADS_DRIVER = """
INSERT INTO ads_coupon_driver_day (
    dt, brand, city_name, driver_id, driver_level, tsh_level, coupon_cnt,
    buy_amount, redeem_orders, redeem_gmv, redeem_amount, refund_amount,
    online_hours, peak_online_hours
)
SELECT dt, brand, city_name, driver_id, driver_level, tsh_level, coupon_cnt,
       buy_amount, redeem_orders, redeem_gmv, redeem_amount, refund_amount,
       ROUND(online_minutes / 60.0, 2),
       ROUND(peak_online_minutes / 60.0, 2)
FROM dws_coupon_driver_day
WHERE dt = ?
"""

SQL_ADS_MARKETING = """
INSERT INTO ads_marketing_city_day (
    dt, brand, city_name, activity_cnt, completed_orders, gmv, awarded_users,
    reward_amount, platform_subsidy, merchant_subsidy, agent_cost, partner_cost,
    subsidy_rate
)
SELECT dt, brand, city_name, activity_cnt, completed_orders, gmv, awarded_users,
       reward_amount, platform_subsidy, merchant_subsidy, agent_cost, partner_cost,
       CASE WHEN gmv > 0 THEN ROUND(reward_amount * 1.0 / gmv, 6) END
FROM dws_marketing_city_day
WHERE dt = ?
"""

SQL_ADS_CARD_REV = """
INSERT INTO ads_card_revenue_city_day (
    dt, brand, city_name, product_cnt, sale_revenue, platform_sale_rev,
    merchant_sale_rev, partner_sale_rev, agent_sale_rev, subsidy, net_revenue,
    buyers, redeemers, redeem_orders, redeem_gmv, net_margin
)
SELECT dt, brand, city_name, product_cnt, sale_revenue, platform_sale_rev,
       merchant_sale_rev, partner_sale_rev, agent_sale_rev, subsidy, net_revenue,
       buyers, redeemers, redeem_orders, redeem_gmv, net_margin
FROM dws_card_revenue_city_day
WHERE dt = ?
"""


SQL_ADS_DRIVER_ASM = """
INSERT INTO ads_driver_day (
    dt, driver_id, driver_name, city_name, supplier, agent, completed_orders,
    gmv, driver_receivable, platform_take, avg_price, online_hours,
    answered_orders, completion_rate, driver_cancel_cnt, passenger_cancel_cnt,
    cs_cancel_cnt, data_source
)
SELECT dt, driver_id, driver_name, city_name, supplier, agent, completed_orders,
       gmv, driver_receivable, platform_take, avg_price, online_hours,
       answered_orders, completion_rate, driver_cancel_cnt, passenger_cancel_cnt,
       cs_cancel_cnt, 'synthetic'
FROM dwd_driver_assessment
WHERE dt = ? AND is_valid = 1
"""


# ---------------- 实物商品 / 权益卡退款 ----------------
SQL_DWD_GOODS = """
INSERT INTO dwd_goods_order (
    src_load_id, order_id, dt, brand, city_name, driver_id, product_id, product_name,
    category, sub_category, qty, unit_price, goods_amount, freight_amount, freight_zone,
    receiver_province, receiver_city, logistics_no, order_status, refund_amount,
    pay_amount, is_valid, invalid_reason
)
SELECT
    load_id, order_id, dt, brand, city_name, driver_id, product_id, product_name,
    category, sub_category, qty, unit_price,
    COALESCE(goods_amount, 0), COALESCE(freight_amount, 0), freight_zone,
    receiver_province, receiver_city, logistics_no, order_status,
    COALESCE(refund_amount, 0),
    COALESCE(goods_amount, 0) + COALESCE(freight_amount, 0) - COALESCE(refund_amount, 0),
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(goods_amount, 0) < 0 OR COALESCE(freight_amount, 0) < 0 THEN 'NEG_AMOUNT'
            WHEN COALESCE(qty, 0) <= 0 OR COALESCE(unit_price, 0) <= 0 THEN 'BAD_QTY'
            WHEN category IS NULL OR category <> 'physical' THEN 'VIRTUAL_IN_GOODS'
            WHEN freight_zone = 'free' AND ABS(COALESCE(freight_amount, 0)) > 0.001 THEN 'FREE_ZONE_SHIPPING_FEE'
            WHEN freight_zone = 'remote' AND COALESCE(freight_amount, 0) <= 0 THEN 'REMOTE_NO_FREIGHT'
            WHEN order_status IN ('shipped', 'completed')
                 AND (logistics_no IS NULL OR logistics_no = '') THEN 'MISSING_LOGISTICS'
            ELSE NULL
        END AS reason
    FROM ods_goods_order
    WHERE dt = ?
) AS t
"""

SQL_DWD_CARD_REFUND = """
INSERT INTO dwd_card_refund (
    src_load_id, refund_id, dt, brand, city_name, driver_id, product_id, product_name,
    buy_amount, redeem_orders, refund_amount, status, reject_reason,
    applied_at, handled_at, is_valid, invalid_reason
)
SELECT
    load_id, refund_id, dt, brand, city_name, driver_id, product_id, product_name,
    COALESCE(buy_amount, 0), COALESCE(redeem_orders, 0), COALESCE(refund_amount, 0),
    status, reject_reason, applied_at, handled_at,
    CASE WHEN reason IS NULL THEN 1 ELSE 0 END,
    reason
FROM (
    SELECT *,
        CASE
            WHEN COALESCE(buy_amount, 0) <= 0 THEN 'BAD_BUY_AMOUNT'
            WHEN COALESCE(refund_amount, 0) < 0 THEN 'NEG_REFUND'
            WHEN COALESCE(refund_amount, 0) > COALESCE(buy_amount, 0) THEN 'REFUND_GT_BUY'
            WHEN status NOT IN ('approved', 'rejected') THEN 'BAD_STATUS'
            WHEN status = 'approved' AND COALESCE(redeem_orders, 0) > 0
                 THEN 'REDEEMED_NOT_REFUNDABLE'
            ELSE NULL
        END AS reason
    FROM ods_card_refund
    WHERE dt = ?
) AS t
"""

SQL_DWS_GOODS = """
INSERT INTO dws_goods_city_day (
    dt, brand, city_name, category, sub_category, freight_zone,
    order_cnt, goods_amount, freight_amount, gmv, refund_orders, refund_amount, buyers
)
SELECT dt, brand, city_name, category, sub_category, freight_zone,
       COUNT(*),
       ROUND(SUM(goods_amount), 2),
       ROUND(SUM(freight_amount), 2),
       ROUND(SUM(goods_amount) + SUM(freight_amount), 2),
       SUM(CASE WHEN order_status = 'refunded' THEN 1 ELSE 0 END),
       ROUND(SUM(refund_amount), 2),
       COUNT(DISTINCT driver_id)
FROM dwd_goods_order
WHERE dt = ? AND is_valid = 1 AND order_status <> 'cancelled'
GROUP BY dt, brand, city_name, category, sub_category, freight_zone
"""

SQL_DWS_CARD_REFUND = """
INSERT INTO dws_card_refund_city_day (
    dt, brand, city_name, apply_cnt, approved_cnt, rejected_cnt,
    rejected_redeem_cnt, apply_amount, refund_amount
)
SELECT dt, brand, city_name,
       COUNT(*),
       SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END),
       SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END),
       SUM(CASE WHEN status = 'rejected' AND redeem_orders > 0 THEN 1 ELSE 0 END),
       ROUND(SUM(buy_amount), 2),
       ROUND(SUM(refund_amount), 2)
FROM dwd_card_refund
WHERE dt = ? AND is_valid = 1
GROUP BY dt, brand, city_name
"""

SQL_ADS_GOODS = """
INSERT INTO ads_goods_city_day (
    dt, brand, city_name, category, sub_category, freight_zone,
    order_cnt, goods_amount, freight_amount, gmv, refund_orders, refund_amount, buyers,
    avg_order_amount, avg_freight, freight_ratio, refund_rate
)
SELECT dt, brand, city_name, category, sub_category, freight_zone,
       order_cnt, goods_amount, freight_amount, gmv, refund_orders, refund_amount, buyers,
       CASE WHEN order_cnt > 0 THEN ROUND(gmv * 1.0 / order_cnt, 2) END,
       CASE WHEN order_cnt > 0 THEN ROUND(freight_amount * 1.0 / order_cnt, 2) END,
       CASE WHEN gmv > 0 THEN ROUND(freight_amount * 1.0 / gmv, 6) END,
       CASE WHEN order_cnt > 0 THEN ROUND(refund_orders * 1.0 / order_cnt, 6) END
FROM dws_goods_city_day
WHERE dt = ?
"""

SQL_ADS_CARD_REFUND = """
INSERT INTO ads_card_refund_city_day (
    dt, brand, city_name, apply_cnt, approved_cnt, rejected_cnt, rejected_redeem_cnt,
    apply_amount, refund_amount, approve_rate, redeem_reject_rate
)
SELECT dt, brand, city_name, apply_cnt, approved_cnt, rejected_cnt, rejected_redeem_cnt,
       apply_amount, refund_amount,
       CASE WHEN apply_cnt > 0 THEN ROUND(approved_cnt * 1.0 / apply_cnt, 6) END,
       CASE WHEN apply_cnt > 0 THEN ROUND(rejected_redeem_cnt * 1.0 / apply_cnt, 6) END
FROM dws_card_refund_city_day
WHERE dt = ?
"""

SQL_ADS_MALL = """
INSERT INTO ads_mall_category_day (
    dt, brand, city_name, category, order_cnt, gmv, freight_income,
    refund_orders, refund_amount, buyers, mall_gmv
)
WITH base AS (
    SELECT dt, brand, city_name FROM dws_fin_city_day WHERE dt = ?
    UNION SELECT dt, brand, city_name FROM dws_card_revenue_city_day WHERE dt = ?
    UNION SELECT dt, brand, city_name FROM dws_goods_city_day WHERE dt = ?
), goods AS (
    SELECT dt, brand, city_name,
           SUM(order_cnt) AS order_cnt,
           ROUND(SUM(gmv), 2) AS gmv,
           ROUND(SUM(freight_amount), 2) AS freight_income,
           SUM(refund_orders) AS refund_orders,
           ROUND(SUM(refund_amount), 2) AS refund_amount,
           SUM(buyers) AS buyers
    FROM dws_goods_city_day
    WHERE dt = ?
    GROUP BY dt, brand, city_name
), card AS (
    SELECT r.dt, r.brand, r.city_name,
           ROUND(r.buyers, 0) AS order_cnt,
           ROUND(r.sale_revenue, 2) AS gmv,
           0 AS freight_income,
           COALESCE(f.approved_cnt, 0) AS refund_orders,
           COALESCE(f.refund_amount, 0) AS refund_amount,
           ROUND(r.buyers, 0) AS buyers
    FROM dws_card_revenue_city_day r
    LEFT JOIN dws_card_refund_city_day f
           ON f.dt = r.dt AND f.brand = r.brand AND f.city_name = r.city_name
    WHERE r.dt = ?
), merged AS (
    SELECT b.dt, b.brand, b.city_name, 'physical' AS category,
           COALESCE(g.order_cnt, 0) AS order_cnt,
           COALESCE(g.gmv, 0) AS gmv,
           COALESCE(g.freight_income, 0) AS freight_income,
           COALESCE(g.refund_orders, 0) AS refund_orders,
           COALESCE(g.refund_amount, 0) AS refund_amount,
           COALESCE(g.buyers, 0) AS buyers
    FROM base b
    LEFT JOIN goods g ON g.dt = b.dt AND g.brand = b.brand AND g.city_name = b.city_name
    UNION ALL
    SELECT b.dt, b.brand, b.city_name, 'virtual' AS category,
           COALESCE(c.order_cnt, 0),
           COALESCE(c.gmv, 0),
           0,
           COALESCE(c.refund_orders, 0),
           COALESCE(c.refund_amount, 0),
           COALESCE(c.buyers, 0)
    FROM base b
    LEFT JOIN card c ON c.dt = b.dt AND c.brand = b.brand AND c.city_name = b.city_name
)
SELECT dt, brand, city_name, category, order_cnt, gmv, freight_income,
       refund_orders, refund_amount, buyers,
       ROUND(mall_gmv, 2) AS mall_gmv
FROM (
    SELECT dt, brand, city_name, category, order_cnt, gmv, freight_income,
           refund_orders, refund_amount, buyers,
           SUM(gmv) OVER (PARTITION BY dt, brand, city_name) AS mall_gmv
    FROM merged
) AS t
"""


def run_dwd(conn, dt: str) -> int:
    t0 = time.time()
    for table in ("dwd_fin_completion", "dwd_coupon_day", "dwd_capacity_day",
                  "dwd_bill_recon", "dwd_order_funnel", "dwd_hourly",
                  "dwd_coupon_driver", "dwd_marketing", "dwd_card_revenue",
                  "dwd_driver_assessment", "dwd_goods_order", "dwd_card_refund"):
        conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
    conn.execute(SQL_DWD_FIN, (dt,))
    conn.execute(SQL_DWD_COUPON, (dt,))
    conn.execute(SQL_DWD_CAPACITY, (dt,))
    conn.execute(SQL_DWD_BILL, (dt,))
    conn.execute(SQL_DWD_ORDER, (dt,))
    conn.execute(SQL_DWD_HOURLY, (dt,))
    conn.execute(SQL_DWD_COUPON_DRIVER, (dt,))
    conn.execute(SQL_DWD_MARKETING, (dt,))
    conn.execute(SQL_DWD_CARD_REV, (dt,))
    conn.execute(SQL_DWD_DRIVER_ASM, (dt,))
    conn.execute(SQL_DWD_GOODS, (dt,))
    conn.execute(SQL_DWD_CARD_REFUND, (dt,))
    tables = ("dwd_fin_completion", "dwd_coupon_day", "dwd_capacity_day",
              "dwd_bill_recon", "dwd_order_funnel", "dwd_hourly",
              "dwd_coupon_driver", "dwd_marketing", "dwd_card_revenue",
              "dwd_driver_assessment", "dwd_goods_order", "dwd_card_refund")
    n = sum(
        conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
        for t in tables
    )
    record_run(conn, JOB_DWD, "DWD", ",".join(tables),
               dt, "incr", n, n, int((time.time() - t0) * 1000))
    return n


def run_dws(conn, dt: str) -> int:
    t0 = time.time()
    tables = ("dws_fin_city_day", "dws_coupon_city_day", "dws_capacity_city_day",
              "dws_bill_city_day", "dws_order_city_day", "dws_hourly_city_day",
              "dws_coupon_driver_day", "dws_marketing_city_day", "dws_card_revenue_city_day",
              "dws_driver_assessment_city_day", "dws_goods_city_day",
              "dws_card_refund_city_day")
    for table in tables:
        conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
    conn.execute(SQL_DWS_FIN, (dt,))
    conn.execute(SQL_DWS_COUPON, (dt,))
    conn.execute(SQL_DWS_CAPACITY, (dt,))
    conn.execute(SQL_DWS_BILL, (dt,))
    conn.execute(SQL_DWS_ORDER, (dt,))
    conn.execute(SQL_DWS_HOURLY, (dt,))
    conn.execute(SQL_DWS_DRIVER, (dt,))
    conn.execute(SQL_DWS_MARKETING, (dt,))
    conn.execute(SQL_DWS_CARD_REV, (dt,))
    conn.execute(SQL_DWS_DRIVER_ASM, (dt,))
    conn.execute(SQL_DWS_GOODS, (dt,))
    conn.execute(SQL_DWS_CARD_REFUND, (dt,))
    n = sum(
        conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
        for t in tables
    )
    record_run(conn, JOB_DWS, "DWS", ",".join(tables),
               dt, "incr", n, n, int((time.time() - t0) * 1000))
    return n


def run_ads(conn, dt: str) -> int:
    t0 = time.time()
    for table in ("ads_city_day", "ads_bill_city_day", "ads_order_funnel_day",
                  "ads_coupon_driver_day", "ads_marketing_city_day",
                  "ads_card_revenue_city_day", "ads_driver_day",
                  "ads_goods_city_day", "ads_card_refund_city_day",
                  "ads_mall_category_day"):
        conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
    conn.execute(SQL_ADS_DAY, (dt, dt, dt))
    conn.execute(SQL_ADS_BILL, (dt,))
    conn.execute(SQL_ADS_FUNNEL, (dt,))
    conn.execute(SQL_ADS_DRIVER, (dt,))
    conn.execute(SQL_ADS_MARKETING, (dt,))
    conn.execute(SQL_ADS_CARD_REV, (dt,))
    conn.execute(SQL_ADS_DRIVER_ASM, (dt,))
    conn.execute(SQL_ADS_GOODS, (dt,))
    conn.execute(SQL_ADS_CARD_REFUND, (dt,))
    conn.execute(SQL_ADS_MALL, (dt, dt, dt, dt, dt))
    tables = ("ads_city_day", "ads_bill_city_day", "ads_order_funnel_day",
              "ads_coupon_driver_day", "ads_marketing_city_day",
              "ads_card_revenue_city_day", "ads_driver_day",
              "ads_goods_city_day", "ads_card_refund_city_day",
              "ads_mall_category_day")
    n = sum(
        conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
        for t in tables
    )
    record_run(conn, JOB_ADS, "ADS", ",".join(tables), dt, "incr", n, n,
               int((time.time() - t0) * 1000))
    return n


def run_goods_dt(conn, dt: str) -> dict[str, int]:
    """只跑实物商品与权益卡退款链路，供造数后快速回填。"""
    t0 = time.time()
    dwd_tables = ("dwd_goods_order", "dwd_card_refund")
    dws_tables = ("dws_goods_city_day", "dws_card_refund_city_day")
    ads_tables = ("ads_goods_city_day", "ads_card_refund_city_day", "ads_mall_category_day")
    with conn:
        for table in (*dwd_tables, *dws_tables, *ads_tables):
            conn.execute(f"DELETE FROM {table} WHERE dt = ?", (dt,))
        conn.execute(SQL_DWD_GOODS, (dt,))
        conn.execute(SQL_DWD_CARD_REFUND, (dt,))
        conn.execute(SQL_DWS_GOODS, (dt,))
        conn.execute(SQL_DWS_CARD_REFUND, (dt,))
        conn.execute(SQL_ADS_GOODS, (dt,))
        conn.execute(SQL_ADS_CARD_REFUND, (dt,))
        conn.execute(SQL_ADS_MALL, (dt, dt, dt, dt, dt))
        counts = {
            "dwd": sum(
                conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
                for t in dwd_tables
            ),
            "dws": sum(
                conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
                for t in dws_tables
            ),
            "ads": sum(
                conn.execute(f"SELECT COUNT(*) FROM {t} WHERE dt = ?", (dt,)).fetchone()[0]
                for t in ads_tables
            ),
        }
        record_run(conn, JOB_GOODS, "ADS", ",".join(ads_tables), dt, "incr",
                   counts["dwd"], counts["ads"], int((time.time() - t0) * 1000))
        lineage.register(conn)
    return counts


def run_dt(conn, dt: str) -> dict[str, int]:
    with conn:
        n_dwd = run_dwd(conn, dt)
        n_dws = run_dws(conn, dt)
        n_ads = run_ads(conn, dt)
        # 血缘描述的是加工程序依赖，不是某一天的数据；幂等登记，重复跑无副作用。
        lineage.register(conn)
    return {"dwd": n_dwd, "dws": n_dws, "ads": n_ads}


def all_dts(conn) -> list[str]:
    """所有事实源出现过的日期并集（账单对账覆盖 1~10 月，完单源只覆盖 8~10 月）。"""
    rows = conn.execute(
        """
        SELECT dt FROM ods_fin_completion
        UNION SELECT dt FROM ods_bill_recon
        UNION SELECT dt FROM ods_order_funnel
        UNION SELECT dt FROM ods_hourly
        UNION SELECT dt FROM ods_coupon_driver
        UNION SELECT dt FROM ods_marketing
        UNION SELECT dt FROM ods_card_revenue
        UNION SELECT dt FROM ods_driver_assessment
        UNION SELECT dt FROM ods_goods_order
        UNION SELECT dt FROM ods_card_refund
        ORDER BY dt
        """
    ).fetchall()
    return [r[0] for r in rows]

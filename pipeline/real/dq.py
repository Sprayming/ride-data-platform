"""真实数据的质量门禁与对账。

与合成数据链路的 dq.py 独立：这里没有主键重复的概念，
代之以「同城同日多批次」「口径不一致」「源表互相矛盾」三类检查。
"""

from __future__ import annotations

from ..db import now

QUARANTINE_THRESHOLD = 0.05

# 行级规则：统计违规行数，表名 + dt 参数
DT_RULES = [
    {
        "code": "FIN_DUP_BATCH",
        "table": "dwd_fin_completion",
        "severity": "warn",
        "desc": "同品牌同城同日出现多批次（按批次 SUM 聚合）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_fin_completion WHERE dt = ?
                GROUP BY brand, city_name HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "FIN_NEG_GMV",
        "table": "dwd_fin_completion",
        "severity": "block",
        "desc": "司机侧 GMV 为负",
        "sql": "SELECT COUNT(*) FROM dwd_fin_completion WHERE dt = ? AND is_valid = 1 AND driver_gmv < 0",
    },
    {
        "code": "FIN_ZERO_ORDER",
        "table": "dwd_fin_completion",
        "severity": "warn",
        "desc": "有 GMV 但完单量为 0",
        "sql": """
            SELECT COUNT(*) FROM dwd_fin_completion
            WHERE dt = ? AND is_valid = 1 AND completed_orders <= 0 AND driver_gmv > 0
        """,
    },
    {
        "code": "FIN_TR_GT_GMV",
        "table": "dwd_fin_completion",
        "severity": "block",
        "desc": "平台抽成大于 GMV（司机应收为负）",
        "sql": """
            SELECT COUNT(*) FROM dwd_fin_completion
            WHERE dt = ? AND is_valid = 1 AND platform_take > driver_gmv
        """,
    },
    {
        "code": "FIN_PRICE_OUTLIER",
        "table": "dwd_fin_completion",
        "severity": "warn",
        "desc": "客单价越界（<3 元 或 >300 元）",
        "sql": """
            SELECT COUNT(*) FROM dwd_fin_completion
            WHERE dt = ? AND is_valid = 1 AND avg_price IS NOT NULL
              AND (avg_price < 3 OR avg_price > 300)
        """,
    },
    {
        "code": "FIN_RAW_GT_ORDERS",
        "table": "dwd_fin_completion",
        "severity": "warn",
        "desc": "「当日完单」大于完单量，说明该列口径不是完单数（疑似完单司机数）",
        "sql": """
            SELECT COUNT(*) FROM dwd_fin_completion
            WHERE dt = ? AND is_valid = 1
              AND completed_drivers_raw > completed_orders
        """,
    },
    {
        "code": "CPN_NEG_AMOUNT",
        "table": "dwd_coupon_day",
        "severity": "block",
        "desc": "券售卡收入/补贴为负",
        "sql": """
            SELECT COUNT(*) FROM dwd_coupon_day
            WHERE dt = ? AND is_valid = 1 AND (sale_revenue < 0 OR total_subsidy < 0)
        """,
    },
    {
        "code": "CPN_REDEEM_GT_BUY",
        "table": "dwd_coupon_day",
        "severity": "warn",
        "desc": "核销人数超过购卡人数 3 倍（跨天卡核销导致）",
        "sql": """
            SELECT COUNT(*) FROM dwd_coupon_day
            WHERE dt = ? AND is_valid = 1 AND redeemers > buyers * 3
        """,
    },
    {
        "code": "CPN_SHARE_GT_ONE",
        "table": "dwd_coupon_day",
        "severity": "warn",
        "desc": "券核销 GMV 超过城市当日 GMV",
        "sql": """
            SELECT COUNT(*) FROM dwd_coupon_day
            WHERE dt = ? AND is_valid = 1 AND city_gmv > 0 AND redeem_gmv > city_gmv * 1.2
        """,
    },
    {
        "code": "CAP_NEG_VALUE",
        "table": "dwd_capacity_day",
        "severity": "block",
        "desc": "运力指标为负",
        "sql": "SELECT COUNT(*) FROM dwd_capacity_day WHERE dt = ? AND is_valid = 0",
    },
    {
        "code": "CAP_COMPLETED_GT_ONLINE",
        "table": "dwd_capacity_day",
        "severity": "warn",
        "desc": "完单司机数大于在线司机数",
        "sql": """
            SELECT COUNT(*) FROM dwd_capacity_day
            WHERE dt = ? AND is_valid = 1 AND completed_drivers > online_drivers * 1.1
        """,
    },
    {
        "code": "BILL_DUP_BATCH",
        "table": "dwd_bill_recon",
        "severity": "info",
        "desc": "同品牌同城同日多批次（增量+非增量，属源结构，仅记录）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_bill_recon WHERE dt = ?
                GROUP BY brand, city_name HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "BILL_DUP_TYPE",
        "table": "dwd_bill_recon",
        "severity": "warn",
        "desc": "同品牌同城同日同批次类型多行（金额不同，疑似子批次，需确认）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_bill_recon WHERE dt = ?
                GROUP BY brand, city_name, is_incremental HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "BILL_DUP_EXACT",
        "table": "dwd_bill_recon",
        "severity": "block",
        "desc": "同品牌同城同日同批次类型且金额完全相同（真重复，会双算）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_bill_recon WHERE dt = ?
                GROUP BY brand, city_name, is_incremental, passenger_receivable,
                         driver_share, insurance, spring_fee, dynamic_fee, card_subsidy
                HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "BILL_NEG_AMOUNT",
        "table": "dwd_bill_recon",
        "severity": "block",
        "desc": "账单乘客应收或司机分成为负",
        "sql": """
            SELECT COUNT(*) FROM dwd_bill_recon
            WHERE dt = ? AND is_valid = 1 AND (passenger_receivable < 0 OR driver_share < 0)
        """,
    },
    {
        "code": "ORDER_DUP_KEY",
        "table": "dwd_order_funnel",
        "severity": "warn",
        "desc": "同品牌同城同渠道同日重复（漏斗表本应唯一）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_order_funnel WHERE dt = ?
                GROUP BY brand, city_name, channel HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "ORDER_COUNT_REVERSE",
        "table": "dwd_order_funnel",
        "severity": "warn",
        "desc": "漏斗环节倒挂（完单>应答 或 应答>发单），保留数据仅告警",
        "sql": """
            SELECT COUNT(*) FROM dwd_order_funnel
            WHERE dt = ? AND invalid_reason IN
                  ('COMPLETED_GT_ANSWERED', 'ANSWERED_GT_REQUEST')
        """,
    },
    {
        "code": "HOUR_BAD_RANGE",
        "table": "dwd_hourly",
        "severity": "block",
        "desc": "小时不在 0~23",
        "sql": """
            SELECT COUNT(*) FROM dwd_hourly
            WHERE dt = ? AND (hour IS NULL OR hour < 0 OR hour > 23)
        """,
    },
    {
        "code": "HOUR_COMPLETED_GT_ANSWERED",
        "table": "dwd_hourly",
        "severity": "warn",
        "desc": "分时完单量大于应答量（超过 2% 容差）",
        "sql": """
            SELECT COUNT(*) FROM dwd_hourly
            WHERE dt = ? AND invalid_reason = 'COMPLETED_GT_ANSWERED'
        """,
    },
    {
        "code": "CARD_BUYER_NEG_AMOUNT",
        "table": "dwd_coupon_buyer",
        "severity": "block",
        "desc": "权益卡购卡/核销/退款金额为负",
        "sql": "SELECT COUNT(*) FROM dwd_coupon_buyer WHERE dt = ? AND is_valid = 0",
    },
    {
        "code": "MKT_NEG_SUBSIDY",
        "table": "dwd_marketing",
        "severity": "block",
        "desc": "营销奖励/补贴为负",
        "sql": """
            SELECT COUNT(*) FROM dwd_marketing
            WHERE dt = ? AND is_valid = 0 AND invalid_reason = 'NEG_SUBSIDY'
        """,
    },
    {
        "code": "MKT_REWARD_GT_GMV",
        "table": "dwd_marketing",
        "severity": "warn",
        "desc": "单活动奖励金额超过订单 GMV（奖励口径异常）",
        "sql": """
            SELECT COUNT(*) FROM dwd_marketing
            WHERE dt = ? AND is_valid = 1 AND gmv > 0 AND reward_amount > gmv * 1.5
        """,
    },
    {
        "code": "REV_DUP_BATCH",
        "table": "dwd_card_revenue",
        "severity": "warn",
        "desc": "同品牌同城同商品同日多批次（按批次 SUM）",
        "sql": """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM dwd_card_revenue WHERE dt = ?
                GROUP BY brand, city_name, product_id HAVING COUNT(*) > 1
            ) AS t
        """,
    },
    {
        "code": "REV_NEG_AMOUNT",
        "table": "dwd_card_revenue",
        "severity": "block",
        "desc": "卖卡收入或补贴为负",
        "sql": "SELECT COUNT(*) FROM dwd_card_revenue WHERE dt = ? AND is_valid = 0",
    },
    {
        "code": "REV_LOSS_OUTLIER",
        "table": "dwd_card_revenue",
        "severity": "warn",
        "desc": "卖卡净收入率高/低异常（净收入 > 收入 或 亏损超过收入 3 倍）",
        "sql": """
            SELECT COUNT(*) FROM dwd_card_revenue
            WHERE dt = ? AND is_valid = 1 AND sale_revenue > 0
              AND (net_revenue > sale_revenue OR net_revenue < -3 * sale_revenue)
        """,
    },
    {
        "code": "DRV_ASM_NEG",
        "table": "dwd_driver_assessment",
        "severity": "block",
        "desc": "司机日事实出现负单量/GMV/应收/时长",
        "sql": "SELECT COUNT(*) FROM dwd_driver_assessment WHERE dt = ? AND is_valid = 0",
    },
    {
        "code": "DRV_ASM_ZERO",
        "table": "dwd_driver_assessment",
        "severity": "warn",
        "desc": "有 GMV 但完单量为 0（合成分配残差）",
        "sql": """
            SELECT COUNT(*) FROM dwd_driver_assessment
            WHERE dt = ? AND is_valid = 1 AND completed_orders = 0 AND gmv > 0
        """,
    },
    # —— 实物商品运费规则：江浙沪包邮、偏远地区必须收运费 ——
    {
        "code": "GOODS_FREE_ZONE_FREIGHT",
        "table": "dwd_goods_order",
        "severity": "block",
        "desc": "江浙沪包邮区实物订单出现运费",
        "sql": """
            SELECT COUNT(*) FROM dwd_goods_order
            WHERE dt = ? AND freight_zone = 'free' AND ABS(COALESCE(freight_amount, 0)) > 0.001
        """,
    },
    {
        "code": "GOODS_REMOTE_NO_FREIGHT",
        "table": "dwd_goods_order",
        "severity": "block",
        "desc": "偏远地区实物订单运费为 0",
        "sql": """
            SELECT COUNT(*) FROM dwd_goods_order
            WHERE dt = ? AND freight_zone = 'remote' AND COALESCE(freight_amount, 0) <= 0
        """,
    },
    {
        "code": "GOODS_MISSING_LOGISTICS",
        "table": "dwd_goods_order",
        "severity": "block",
        "desc": "已发货实物订单缺少物流单号",
        "sql": """
            SELECT COUNT(*) FROM dwd_goods_order
            WHERE dt = ? AND order_status IN ('shipped', 'completed')
              AND (logistics_no IS NULL OR logistics_no = '')
        """,
    },
    {
        "code": "GOODS_VIRTUAL_ITEM",
        "table": "dwd_goods_order",
        "severity": "block",
        "desc": "虚拟权益商品混入实物订单表（应只出现在卡券链路）",
        "sql": """
            SELECT COUNT(*) FROM dwd_goods_order
            WHERE dt = ? AND (category IS NULL OR category <> 'physical')
        """,
    },
    {
        "code": "GOODS_BAD_AMOUNT",
        "table": "dwd_goods_order",
        "severity": "block",
        "desc": "实物订单金额或数量异常（负数 / 数量为 0）",
        "sql": """
            SELECT COUNT(*) FROM dwd_goods_order
            WHERE dt = ? AND is_valid = 0 AND invalid_reason IN ('NEG_AMOUNT', 'BAD_QTY')
        """,
    },
    # —— 权益卡：核销后不可退款 ——
    {
        "code": "REFUND_CARD_REDEEMED",
        "table": "dwd_card_refund",
        "severity": "block",
        "desc": "已核销权益卡仍被通过退款（违反「核销后不可退」）",
        "sql": """
            SELECT COUNT(*) FROM dwd_card_refund
            WHERE dt = ? AND status = 'approved' AND COALESCE(redeem_orders, 0) > 0
        """,
    },
    {
        "code": "REFUND_GT_BUY",
        "table": "dwd_card_refund",
        "severity": "block",
        "desc": "退款金额超过购卡金额",
        "sql": """
            SELECT COUNT(*) FROM dwd_card_refund
            WHERE dt = ? AND COALESCE(refund_amount, 0) > COALESCE(buy_amount, 0) + 0.001
        """,
    },
    {
        "code": "REFUND_BAD_STATUS",
        "table": "dwd_card_refund",
        "severity": "warn",
        "desc": "退款申请状态不在 approved/rejected 内",
        "sql": """
            SELECT COUNT(*) FROM dwd_card_refund
            WHERE dt = ? AND invalid_reason = 'BAD_STATUS'
        """,
    },
]


def _scalar(conn, sql: str, params=()) -> float:
    row = conn.execute(sql, params).fetchone()
    return row[0] if row and row[0] is not None else 0.0


def _save(conn, table, dt, code, severity, passed, value, threshold, detail) -> None:
    conn.execute(
        """
        INSERT INTO meta_dq_result
            (table_name, dt, rule_code, severity, passed, metric_value, threshold, detail, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (table, dt, code, severity, 1 if passed else 0, float(value), str(threshold), detail, now()),
    )


def check_dt(conn, dt: str, verbose: bool = False) -> bool:
    """行级质量检查 + 分区闸门。返回 False 表示不应继续下游聚合。"""
    conn.execute("DELETE FROM meta_dq_result WHERE dt = ? AND table_name LIKE 'dwd_%'", (dt,))

    for rule in DT_RULES:
        n = _scalar(conn, rule["sql"], (dt,))
        passed = n == 0
        _save(conn, rule["table"], dt, rule["code"], rule["severity"],
              passed, n, "0", rule["desc"])
        if verbose and not passed:
            print(f"      DQ  {rule['code']:26s} {int(n):>6,} 行  ({rule['desc']})")

    total = _scalar(conn, "SELECT COUNT(*) FROM dwd_fin_completion WHERE dt = ?", (dt,))
    invalid = _scalar(
        conn, "SELECT COUNT(*) FROM dwd_fin_completion WHERE dt = ? AND is_valid = 0", (dt,)
    )
    ratio = invalid / total if total else 0.0
    blocked = ratio > QUARANTINE_THRESHOLD
    _save(conn, "dwd_fin_completion", dt, "PARTITION_GATE", "block", not blocked,
          round(ratio, 6), QUARANTINE_THRESHOLD, f"隔离 {int(invalid):,}/{int(total):,} 行")
    if verbose or blocked:
        print(f"    {dt}  质量: 隔离 {int(invalid):,}/{int(total):,} 行 ({ratio:.3%})"
              f"  {'通过' if not blocked else '阻断!'}")
    return not blocked


REAL_TABLES = (
    "dwd_fin_completion", "dwd_coupon_day", "dwd_capacity_day",
    "dwd_bill_recon", "dwd_order_funnel", "dwd_hourly",
    "dwd_coupon_buyer", "dwd_marketing", "dwd_card_revenue",
    "dwd_driver_assessment", "dwd_goods_order", "dwd_card_refund",
)


def report(conn, dt: str | None = None) -> None:
    where = "WHERE table_name IN ('" + "','".join(REAL_TABLES) + "')"
    params: tuple = ()
    if dt:
        where += " AND dt = ?"
        params = (dt,)
    print("\n=== 真实数据质量汇总 ===")
    print(f"  {'规则':<28}{'级别':<8}{'失败天数':>8}{'累计值':>14}")
    rows = conn.execute(
        f"""
        SELECT rule_code, severity,
               SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END) AS failed_days,
               SUM(metric_value) AS total_value
        FROM meta_dq_result
        {where}
        GROUP BY rule_code, severity ORDER BY severity DESC, rule_code
        """,
        params,
    ).fetchall()
    for r in rows:
        print(f"  {r['rule_code']:<28}{r['severity']:<8}{r['failed_days']:>8}{r['total_value']:>14,.2f}")


def reconcile(conn, verbose: bool = True) -> bool:
    """三层一致性：ODS → DWS → ADS，逐日比对，差异必须为 0。"""
    bad = 0
    rows = conn.execute(
        """
        SELECT a.dt,
               ROUND(SUM(a.completed_orders), 2) AS ads_orders,
               ROUND(SUM(a.gmv), 2) AS ads_gmv,
               (SELECT ROUND(SUM(order_qty), 2) FROM ods_fin_completion o
                 WHERE o.dt = a.dt) AS ods_orders,
               (SELECT ROUND(SUM(driver_gmv), 2) FROM ods_fin_completion o
                 WHERE o.dt = a.dt) AS ods_gmv
        FROM ads_city_day a
        GROUP BY a.dt ORDER BY a.dt
        """
    ).fetchall()
    for r in rows:
        ok = abs(r["ads_orders"] - r["ods_orders"]) < 0.01 and abs(r["ads_gmv"] - r["ods_gmv"]) < 0.01
        if not ok:
            bad += 1
            print(f"  !! {r['dt']} ADS 完单 {r['ads_orders']:,.2f} vs ODS {r['ods_orders']:,.2f}；"
                  f"GMV {r['ads_gmv']:,.2f} vs {r['ods_gmv']:,.2f}")
    if verbose:
        print(f"  ADS↔ODS 逐日对账: {len(rows)} 天, 不一致 {bad} 天")

    # 券与运力：DWS 汇总 vs ODS
    checks = [
        ("券核销订单", "dws_coupon_city_day", "redeem_orders", "ods_coupon_day", "redeem_orders"),
        ("券售卡收入", "dws_coupon_city_day", "sale_revenue", "ods_coupon_day", "sale_revenue"),
        ("券补贴", "dws_coupon_city_day", "total_subsidy", "ods_coupon_day", "total_subsidy"),
        ("在线运力", "dws_capacity_city_day", "online_drivers", "ods_capacity", "online_drivers"),
        ("完单运力", "dws_capacity_city_day", "completed_drivers", "ods_capacity", "completed_drivers"),
        ("账单乘客应收", "dws_bill_city_day", "passenger_receivable", "ods_bill_recon", "passenger_receivable"),
        ("账单运力分成", "dws_bill_city_day", "driver_share", "ods_bill_recon", "driver_share"),
        ("漏斗发单量", "dws_order_city_day", "request_cnt", "ods_order_funnel", "request_cnt"),
        ("漏斗完单量", "dws_order_city_day", "completed_cnt", "ods_order_funnel", "completed_cnt"),
        ("分时完单量", "dws_hourly_city_day", "completed_cnt", "ods_hourly", "completed_cnt"),
        ("权益卡核销单", "dws_coupon_buyer_day", "redeem_orders", "ods_coupon_buyer", "redeem_orders"),
        ("权益卡核销额", "dws_coupon_buyer_day", "redeem_amount", "ods_coupon_buyer", "redeem_amount"),
        ("营销奖励金额", "dws_marketing_city_day", "reward_amount", "ods_marketing", "reward_amount"),
        ("营销订单GMV", "dws_marketing_city_day", "gmv", "ods_marketing", "gmv"),
        ("卖卡收入", "dws_card_revenue_city_day", "sale_revenue", "ods_card_revenue", "total_sale_revenue"),
        ("卖卡补贴", "dws_card_revenue_city_day", "subsidy", "ods_card_revenue", "total_subsidy"),
        ("卖卡核销单", "dws_card_revenue_city_day", "redeem_orders", "ods_card_revenue", "redeem_orders"),
    ]
    for name, dws_t, dws_c, ods_t, ods_c in checks:
        # 只比已加工过的 dt，避免「DWS 只有 1 天、ODS 有 69 天」的假不一致
        day_rows = conn.execute(
            f"""
            SELECT d.dt, ROUND(SUM(d.{dws_c}), 2) AS dws_v,
                   (SELECT ROUND(SUM(o.{ods_c}), 2) FROM {ods_t} o WHERE o.dt = d.dt) AS ods_v
            FROM {dws_t} d GROUP BY d.dt
            """
        ).fetchall()
        diff_days = [r for r in day_rows if abs((r["dws_v"] or 0) - (r["ods_v"] or 0)) >= 0.01]
        bad += len(diff_days)
        if verbose:
            print(f"  {name:<10} 逐日对账 {len(day_rows)} 天, 不一致 {len(diff_days)} 天")
        for r in diff_days[:3]:
            print(f"      !! {r['dt']} DWS={r['dws_v']} ODS={r['ods_v']}")

    # 两个来源交叉校验：权益卡买家明细 vs 卡券分天（同一天核销订单应一致）
    cross = conn.execute(
        """
        SELECT d.dt, ROUND(SUM(d.redeem_orders), 0) AS buyers,
               (SELECT ROUND(SUM(c.redeem_orders), 0) FROM dws_coupon_city_day c
                 WHERE c.dt = d.dt) AS city
        FROM dws_coupon_buyer_day d GROUP BY d.dt
        """
    ).fetchall()
    cross_bad = [r for r in cross if r["city"] is not None and abs(r["buyers"] - r["city"]) > 2]
    bad += len(cross_bad)
    if verbose:
        print(f"  权益卡买家明细 × 卡券分天 核销订单: {len(cross)} 天, 不一致 {len(cross_bad)} 天")
    for r in cross_bad[:3]:
        print(f"      !! {r['dt']} 买家明细={r['buyers']} 卡券分天={r['city']}")

    # 司机日事实（合成）↔ 城市真实总量：单量/GMV/抽成必须对齐，在线时长允许 0.5% 误差
    drv = conn.execute(
        """
        SELECT d.dt, d.city_name, d.completed_orders, d.gmv, d.platform_take, d.online_hours,
               f.orders AS fin_orders, f.gmv AS fin_gmv, f.take AS fin_take,
               COALESCE(c.online_hours, 0) AS cap_hours
        FROM dws_driver_assessment_city_day d
        JOIN (
            SELECT city_name, dt, SUM(completed_orders) AS orders,
                   SUM(driver_gmv) AS gmv, SUM(platform_take) AS take
            FROM dwd_fin_completion WHERE is_valid = 1 GROUP BY 1, 2
        ) f ON f.city_name = d.city_name AND f.dt = d.dt
        LEFT JOIN (
            SELECT city_name, dt, SUM(online_hours) AS online_hours
            FROM dwd_capacity_day WHERE is_valid = 1 GROUP BY 1, 2
        ) c ON c.city_name = d.city_name AND c.dt = d.dt
        """
    ).fetchall()
    drv_bad = []
    for r in drv:
        # 运力源当天没有在线时长时，不做时长断言（单量/GMV/抽成仍然必须对齐）
        hour_ok = True if not r["cap_hours"] else (
            abs((r["online_hours"] or 0) - r["cap_hours"]) <= max(0.5, r["cap_hours"] * 0.005)
        )
        if (abs(r["completed_orders"] - r["fin_orders"]) > 0.05
                or abs(r["gmv"] - r["fin_gmv"]) > 0.05
                or abs(r["platform_take"] - r["fin_take"]) > 0.05
                or not hour_ok):
            drv_bad.append(r)
    bad += len(drv_bad)
    if verbose:
        print(f"  司机日事实 × 城市真实总量: {len(drv):,} 个城市日, 不一致 {len(drv_bad)} 个")
    for r in drv_bad[:3]:
        print(f"      !! {r['dt']} {r['city_name']} 单量 {r['completed_orders']}/{r['fin_orders']}，"
              f"GMV {r['gmv']}/{r['fin_gmv']}，抽成 {r['platform_take']}/{r['fin_take']}，"
              f"时长 {r['online_hours']}/{r['cap_hours']}")

    # 账单（乘客应收口径）vs 完单源（司机侧GMV）：逐月交叉校验，只比双方都有数据的月份
    month_rows = conn.execute(
        """
        SELECT substr(b.dt, 1, 7) AS ym,
               ROUND(SUM(b.passenger_receivable), 2) AS bill_gmv,
               (SELECT ROUND(SUM(f.driver_gmv), 2) FROM ods_fin_completion f
                 WHERE substr(f.dt, 1, 7) = substr(b.dt, 1, 7)) AS fin_gmv
        FROM ods_bill_recon b
        GROUP BY ym HAVING fin_gmv IS NOT NULL ORDER BY ym
        """
    ).fetchall()
    for r in month_rows:
        diff = abs(r["bill_gmv"] - r["fin_gmv"]) / r["fin_gmv"] if r["fin_gmv"] else 0
        status = "一致" if diff <= 0.02 else "偏差偏大"
        if diff > 0.02:
            bad += 1
        if verbose:
            print(f"  {r['ym']} 账单乘客应收 vs 完单源GMV: {r['bill_gmv']:,.2f}/{r['fin_gmv']:,.2f}"
                  f" (差 {diff:.2%}) {status}")

    # 卖卡收入 vs 卡券分天：两者都是券口径但人群不同（卖卡收入只含付费卡），只做展示不做断言
    if verbose:
        for r in conn.execute(
            """
            SELECT substr(v.dt, 1, 7) AS ym,
                   ROUND(SUM(v.sale_revenue), 2) AS rev,
                   (SELECT ROUND(SUM(c.sale_revenue), 2) FROM dws_coupon_city_day c
                     WHERE substr(c.dt, 1, 7) = substr(v.dt, 1, 7)) AS coupon_rev,
                   ROUND(SUM(v.redeem_orders), 0) AS rev_orders,
                   (SELECT ROUND(SUM(c.redeem_orders), 0) FROM dws_coupon_city_day c
                     WHERE substr(c.dt, 1, 7) = substr(v.dt, 1, 7)) AS coupon_orders
            FROM dws_card_revenue_city_day v
            GROUP BY ym ORDER BY ym
            """
        ):
            print(f"  {r['ym']} 卖卡收入 {r['rev']:,.2f} vs 卡券分天 {r['coupon_rev']:,.2f}；"
                  f"核销单 {r['rev_orders']:,.0f} vs {r['coupon_orders']:,.0f}（口径不同，仅参考）")
    # 实物商品：DWS 汇总 vs ODS 明细（成交口径剔除取消单）
    goods = conn.execute(
        """
        SELECT d.dt,
               ROUND(SUM(d.gmv), 2) AS dws_gmv,
               ROUND(SUM(d.freight_amount), 2) AS dws_freight,
               (SELECT ROUND(SUM(goods_amount + freight_amount), 2) FROM ods_goods_order o
                 WHERE o.dt = d.dt AND order_status <> 'cancelled') AS ods_gmv,
               (SELECT ROUND(SUM(freight_amount), 2) FROM ods_goods_order o
                 WHERE o.dt = d.dt AND order_status <> 'cancelled') AS ods_freight
        FROM dws_goods_city_day d GROUP BY d.dt ORDER BY d.dt
        """
    ).fetchall()
    goods_bad = [
        r for r in goods
        if abs((r["dws_gmv"] or 0) - (r["ods_gmv"] or 0)) >= 0.01
        or abs((r["dws_freight"] or 0) - (r["ods_freight"] or 0)) >= 0.01
    ]
    bad += len(goods_bad)
    if verbose:
        print(f"  实物商品 DWS↔ODS 逐日对账: {len(goods)} 天, 不一致 {len(goods_bad)} 天")
    for r in goods_bad[:3]:
        print(f"      !! {r['dt']} GMV {r['dws_gmv']}/{r['ods_gmv']}，"
              f"运费 {r['dws_freight']}/{r['ods_freight']}")

    # 权益卡退款：DWS vs ODS（只比通过单，拒绝单不计入退款金额）
    refunds = conn.execute(
        """
        SELECT d.dt,
               SUM(d.approved_cnt) AS dws_cnt,
               ROUND(SUM(d.refund_amount), 2) AS dws_amount,
               (SELECT COUNT(*) FROM ods_card_refund o
                 WHERE o.dt = d.dt AND o.status = 'approved') AS ods_cnt,
               (SELECT ROUND(SUM(refund_amount), 2) FROM ods_card_refund o
                 WHERE o.dt = d.dt AND o.status = 'approved') AS ods_amount
        FROM dws_card_refund_city_day d
        GROUP BY d.dt ORDER BY d.dt
        """
    ).fetchall()
    refund_bad = [
        r for r in refunds
        if abs((r["dws_cnt"] or 0) - (r["ods_cnt"] or 0)) > 0.01
        or abs((r["dws_amount"] or 0) - (r["ods_amount"] or 0)) >= 0.01
    ]
    bad += len(refund_bad)
    if verbose:
        print(f"  权益卡退款 DWS↔ODS 逐日对账: {len(refunds)} 天, 不一致 {len(refund_bad)} 天")

    # 品类占比：实物 + 虚拟的 mall_gmv 必须等于当日各品类 GMV 之和
    mall = conn.execute(
        """
        SELECT dt, brand, city_name, ROUND(SUM(gmv), 2) AS sum_gmv, MAX(mall_gmv) AS mall_gmv
        FROM ads_mall_category_day GROUP BY dt, brand, city_name
        """
    ).fetchall()
    mall_bad = [r for r in mall if abs((r["sum_gmv"] or 0) - (r["mall_gmv"] or 0)) >= 0.01]
    bad += len(mall_bad)
    if verbose:
        print(f"  品类GMV占比 恒等式校验: {len(mall):,} 个城市日, 不一致 {len(mall_bad)} 个")

    return bad == 0

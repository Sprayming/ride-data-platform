"""真实数据链路的血缘登记。

合成链路的血缘由 pipeline/scheduler.py 在跑批时登记；真实链路
（pipeline/real）原来没有登记，导致数据中台看板的「血缘」页在
真实数据下是空的。这里把 ODS → DWD → DWS → ADS 的依赖关系
显式声明成常量，并在跑批时幂等写入 meta_lineage_edge。

原则：
- 血缘描述的是「加工程序的依赖」，不是某一天的数据，所以按 job 登记一次即可；
- 重复登记必须安全：SQLite 用 INSERT OR IGNORE，MySQL 用 INSERT IGNORE；
- 只登记真实链路（job_id 以 real_ 开头），不和合成链路混在一起。
"""

from __future__ import annotations

from .. import mysql_compat
from ..db import now

JOB_DWD = "real_dwd_build_dt"
JOB_DWS = "real_dws_build_dt"
JOB_ADS = "real_ads_build_dt"

# (job_id, 上游表, 下游表, 加工说明)
EDGES: list[tuple[str, str, str, str]] = [
    # —— ODS → DWD：清洗、标准化、有效性标记 ——
    (JOB_DWD, "ods_fin_completion", "dwd_fin_completion", "完单源字段标准化 + 品牌/城市对齐"),
    (JOB_DWD, "ods_coupon_day", "dwd_coupon_day", "券日汇总清洗 + 类型归一"),
    (JOB_DWD, "ods_capacity", "dwd_capacity_day", "运力日汇总清洗"),
    (JOB_DWD, "ods_bill_recon", "dwd_bill_recon", "账单对账明细清洗"),
    (JOB_DWD, "ods_order_funnel", "dwd_order_funnel", "订单漏斗清洗"),
    (JOB_DWD, "ods_hourly", "dwd_hourly", "分时汇总清洗"),
    (JOB_DWD, "ods_coupon_driver", "dwd_coupon_driver", "司机券明细清洗"),
    (JOB_DWD, "ods_marketing", "dwd_marketing", "营销活动清洗"),
    (JOB_DWD, "ods_card_revenue", "dwd_card_revenue", "卖卡收入清洗"),
    (JOB_DWD, "ods_driver_assessment", "dwd_driver_assessment", "司机考核表标准化 + 有效性标记"),
    # —— DWD → DWS：按品牌 × 城市 × 日聚合 ——
    (JOB_DWS, "dwd_fin_completion", "dws_fin_city_day", "按品牌×城市×日聚合完单与收入"),
    (JOB_DWS, "dwd_coupon_day", "dws_coupon_city_day", "按品牌×城市×日聚合券数据"),
    (JOB_DWS, "dwd_capacity_day", "dws_capacity_city_day", "按品牌×城市×日聚合运力"),
    (JOB_DWS, "dwd_bill_recon", "dws_bill_city_day", "按品牌×城市×日聚合账单对账"),
    (JOB_DWS, "dwd_order_funnel", "dws_order_city_day", "按品牌×城市×日聚合订单漏斗"),
    (JOB_DWS, "dwd_hourly", "dws_hourly_city_day", "按品牌×城市×日聚合分时数据"),
    (JOB_DWS, "dwd_coupon_driver", "dws_coupon_driver_day", "按城市×日聚合司机券"),
    (JOB_DWS, "dwd_marketing", "dws_marketing_city_day", "按品牌×城市×日聚合营销活动"),
    (JOB_DWS, "dwd_card_revenue", "dws_card_revenue_city_day", "按品牌×城市×日聚合卖卡收入"),
    (JOB_DWS, "dwd_driver_assessment", "dws_driver_assessment_city_day", "按城市×日聚合司机考核"),
    # —— DWS → ADS：指标宽表 ——
    (JOB_ADS, "dws_fin_city_day", "ads_city_day", "城市日指标：完单与收入"),
    (JOB_ADS, "dws_coupon_city_day", "ads_city_day", "城市日指标：券维度"),
    (JOB_ADS, "dws_capacity_city_day", "ads_city_day", "城市日指标：运力维度"),
    (JOB_ADS, "dws_bill_city_day", "ads_bill_city_day", "账单对账指标宽表"),
    (JOB_ADS, "dws_order_city_day", "ads_order_funnel_day", "订单漏斗指标宽表"),
    (JOB_ADS, "dws_coupon_driver_day", "ads_coupon_driver_day", "司机券指标宽表"),
    (JOB_ADS, "dws_marketing_city_day", "ads_marketing_city_day", "营销活动指标宽表"),
    (JOB_ADS, "dws_card_revenue_city_day", "ads_card_revenue_city_day", "卖卡收入指标宽表"),
    # 司机日事实在真实链路里从 DWD 直出（ads_driver_day），不经过 DWS。
    (JOB_ADS, "dwd_driver_assessment", "ads_driver_day", "司机日事实（DWD 直出）"),
    # —— 司机商城：实物商品与权益卡退款 ——
    (JOB_DWD, "ods_goods_order", "dwd_goods_order", "实物订单清洗 + 运费区/物流单号校验"),
    (JOB_DWD, "ods_card_refund", "dwd_card_refund", "权益卡退款申请清洗 + 核销校验"),
    (JOB_DWS, "dwd_goods_order", "dws_goods_city_day", "按品牌×城市×品类×运费区聚合实物订单"),
    (JOB_DWS, "dwd_card_refund", "dws_card_refund_city_day", "按品牌×城市×日聚合退款申请"),
    (JOB_ADS, "dws_goods_city_day", "ads_goods_city_day", "实物商品指标宽表（含运费收入）"),
    (JOB_ADS, "dws_card_refund_city_day", "ads_card_refund_city_day", "权益卡退款指标宽表"),
    (JOB_ADS, "dws_goods_city_day", "ads_mall_category_day", "商城品类指标：实物商品"),
    (JOB_ADS, "dws_card_revenue_city_day", "ads_mall_category_day", "商城品类指标：虚拟权益"),
    (JOB_ADS, "dws_card_refund_city_day", "ads_mall_category_day", "商城品类指标：权益卡退款"),
]


def register(conn) -> int:
    """幂等登记真实链路血缘，返回本次新增条数。"""

    sqlite_sql = (
        "INSERT OR IGNORE INTO meta_lineage_edge"
        " (upstream_table, downstream_table, job_id, transform_desc, created_at)"
        " VALUES (?, ?, ?, ?, ?)"
    )
    mysql_sql = (
        "INSERT IGNORE INTO meta_lineage_edge"
        " (upstream_table, downstream_table, job_id, transform_desc, created_at)"
        " VALUES (?, ?, ?, ?, ?)"
    )
    sql = mysql_sql if mysql_compat.is_mysql(conn) else sqlite_sql
    added = 0
    for job_id, upstream, downstream, desc in EDGES:
        cursor = conn.execute(sql, (upstream, downstream, job_id, desc, now()))
        if cursor.rowcount and cursor.rowcount > 0:
            added += cursor.rowcount
    return added


def list_edges(conn) -> list[dict]:
    rows = conn.execute(
        "SELECT upstream_table, downstream_table, job_id, transform_desc"
        " FROM meta_lineage_edge WHERE job_id LIKE 'real_%'"
        " ORDER BY job_id, upstream_table, downstream_table"
    ).fetchall()
    return [dict(row) for row in rows]

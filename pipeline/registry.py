"""指标注册表：唯一事实源。

任何下游（NL2SQL / Agent / 看板）取数都必须经过 metric_id，
不允许绕过注册表直接写 SQL 或口头约定口径。
"""

from __future__ import annotations

import json
from pathlib import Path

from .db import ROOT

CONF = ROOT / "conf" / "metrics.json"

# subject → 物理表
SUBJECT_TABLE = {
    # 真实数据链路（主链路）
    "city_day": "ads_city_day",
    "bill_day": "ads_bill_city_day",
    "order_day": "ads_order_funnel_day",
    "driver_day": "ads_coupon_driver_day",
    "marketing_day": "ads_marketing_city_day",
    "revenue_day": "ads_card_revenue_city_day",
    # 司机商城：实物商品、商城品类、权益卡退款
    "goods_day": "ads_goods_city_day",
    "mall_day": "ads_mall_category_day",
    "refund_day": "ads_card_refund_city_day",
    # 合成数据链路（保留用于单测与回归）
    "city": "ads_city_day_metric",
    "driver": "ads_driver_day_metric",
    "coupon": "ads_coupon_day_metric",
    "driver_active": "dws_driver_day",
}

# group_by → SQL 表达式（白名单，防止注入）
GROUP_EXPR = {
    "day": "t.dt",
    "month": "substr(t.dt, 1, 7)",
    "city": "t.city_id",
    "brand": "t.brand",
    "tsh_level": "t.tsh_level",
    "driver_level": "t.driver_level",
    "coupon_type": "t.coupon_type",
    # 商品品类与运费区（司机商城）
    "category": "t.category",
    "sub_category": "t.sub_category",
    "freight_zone": "t.freight_zone",
}

# 真实链路没有城市维表，直接用城市名作为分组列
CITY_NAME_SUBJECTS = {
    "city_day", "bill_day", "order_day", "driver_day", "marketing_day", "revenue_day",
    "goods_day", "mall_day", "refund_day",
}


def load_metrics() -> dict:
    return json.loads(CONF.read_text(encoding="utf-8"))


def get_metric(metric_id: str) -> dict:
    data = load_metrics()
    for m in data["metrics"]:
        if m["id"] == metric_id:
            return m
    raise ValueError(f"未知指标: {metric_id}")


def catalog() -> dict:
    data = load_metrics()
    return {
        "version": data["version"],
        "updated_at": data["updated_at"],
        "count": len(data["metrics"]),
        "metrics": data["metrics"],
    }


def _value_expr(metric: dict) -> str:
    agg = metric["agg"]
    if agg == "sum":
        return f"ROUND(SUM(t.{metric['column']}), 4)"
    if agg == "distinct":
        return f"COUNT(DISTINCT t.{metric['column']})"
    if agg == "avg":
        return f"ROUND(AVG(t.{metric['column']}), 6)"
    if agg == "ratio":
        num = metric["numerator"]
        den = metric["denominator"]
        num_sql = (
            " + ".join(f"SUM(t.{c})" for c in num) if isinstance(num, list) else f"SUM(t.{num})"
        )
        den_sql = (
            " + ".join(f"SUM(t.{c})" for c in den) if isinstance(den, list) else f"SUM(t.{den})"
        )
        return f"ROUND(({num_sql}) * 1.0 / NULLIF({den_sql}, 0), 6)"
    raise ValueError(f"不支持的聚合方式: {agg}")


def query(metric_id: str, start: str, end: str, group_by: str = "day") -> dict:
    metric = get_metric(metric_id)
    subject = metric["subject"]
    groups = metric["groups"]

    if group_by not in groups:
        raise ValueError(f"指标 {metric_id} 不支持按 {group_by} 分组，可选: {groups}")
    if start > end:
        raise ValueError("start 不能晚于 end")

    table = SUBJECT_TABLE[subject]
    if group_by == "city" and subject in CITY_NAME_SUBJECTS:
        group_expr = "t.city_name"
    else:
        group_expr = GROUP_EXPR[group_by]
    value_expr = _value_expr(metric)

    where = ["t.dt BETWEEN ? AND ?"]
    params: list = [start, end]
    # 活跃司机只统计当天有完成单的司机
    if subject == "driver_active":
        where.append("t.completed_orders > 0")

    label_expr = "NULL"
    if group_by == "city":
        if subject in CITY_NAME_SUBJECTS:
            label_expr = "t.city_name"
        else:
            label_expr = "(SELECT city_name FROM ods_city c WHERE c.city_id = t.city_id)"
    elif group_by == "brand":
        label_expr = "t.brand"

    sql = f"""
        SELECT {group_expr} AS grp, {label_expr} AS label, {value_expr} AS value
        FROM {table} t
        WHERE {' AND '.join(where)}
        GROUP BY {group_expr}
        ORDER BY grp
    """
    from .db import connect

    conn = connect()
    try:
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()

    return {
        "metric": {
            "id": metric["id"],
            "name": metric["name"],
            "definition": metric["definition"],
            "formula": metric["formula"],
            "unit": metric["unit"],
            "version": metric["version"],
        },
        "range": {"start": start, "end": end, "group_by": group_by},
        "rows": [
            {"key": r["grp"], "label": r["label"], "value": r["value"]} for r in rows
        ],
    }


def validate_registry() -> list[str]:
    """启动时自检：指标配置与物理表/分组是否对得上。"""
    problems = []
    data = load_metrics()
    seen = set()
    for m in data["metrics"]:
        mid = m.get("id")
        if not mid:
            problems.append("存在缺少 id 的指标")
            continue
        if mid in seen:
            problems.append(f"指标 id 重复: {mid}")
        seen.add(mid)
        if m.get("subject") not in SUBJECT_TABLE:
            problems.append(f"{mid}: 未知 subject {m.get('subject')}")
        if m.get("agg") not in {"sum", "ratio", "distinct", "avg"}:
            problems.append(f"{mid}: 未知 agg {m.get('agg')}")
        for g in m.get("groups", []):
            if g not in GROUP_EXPR:
                problems.append(f"{mid}: 未知分组 {g}")
    return problems

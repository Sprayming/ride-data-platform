"""Agent 工具层：把只读指标接口包成可调用函数。

直接复用 api.main 里的查询函数，不再走 HTTP，CLI 和接口服务都能用。
写操作（上传 / 恢复）刻意不放进 Agent 工具，仍由「数据入库」页做预检和人工确认。
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from api import main as api


def _watermark() -> str | None:
    data = api.pipeline_watermark()
    return (data.get("datasets") or {}).get("real") or data.get("latest_dt")


def list_metrics() -> dict:
    return api.metrics_catalog()


def query_metric(
    metric: str,
    start: str | None = None,
    end: str | None = None,
    group_by: str = "day",
) -> dict:
    if end is None:
        end = _watermark() or date.today().isoformat()
    if start is None:
        start = (date.fromisoformat(end) - timedelta(days=6)).isoformat()
    return api.metrics(metric=metric, start=start, end=end, group_by=group_by)


def get_watermark() -> dict:
    return api.pipeline_watermark()


def get_pipeline_status() -> dict:
    return api.pipeline_status(dataset="real")


def get_dq_report(dt: str | None = None) -> dict:
    return api.dq_report(dt=dt)


def get_dq_failures(
    dt: str | None = None, table: str | None = None, limit: int = 20
) -> dict:
    return api.dq_detail(dt=dt, table=table, dataset="real", limit=limit)


def get_lineage(table: str | None = None) -> dict:
    return api.lineage(table=table)


TOOL_SPECS: dict[str, dict[str, Any]] = {
    "list_metrics": {
        "description": "列出所有可用指标 id 与口径说明",
        "args": {},
    },
    "query_metric": {
        "description": "按指标查 ADS 指标值；不传日期默认最近 7 天",
        "args": {
            "metric": "指标 id",
            "start": "YYYY-MM-DD，可选",
            "end": "YYYY-MM-DD，可选",
            "group_by": "day/month/city/brand/category/sub_category/freight_zone，可选",
        },
    },
    "get_watermark": {
        "description": "查看真实数据最新水位/最新日期",
        "args": {},
    },
    "get_pipeline_status": {
        "description": "查看 ODS/DWD/DWS/ADS 各层最近跑批与质量状态",
        "args": {},
    },
    "get_dq_report": {
        "description": "查看数据质量规则通过/失败汇总",
        "args": {"dt": "YYYY-MM-DD，可选"},
    },
    "get_dq_failures": {
        "description": "查看质量失败明细",
        "args": {"dt": "可选", "table": "可选", "limit": "可选，默认 20"},
    },
    "get_lineage": {
        "description": "查看表级血缘上下游",
        "args": {"table": "可选表名"},
    },
}

FUNCS = {
    "list_metrics": list_metrics,
    "query_metric": query_metric,
    "get_watermark": get_watermark,
    "get_pipeline_status": get_pipeline_status,
    "get_dq_report": get_dq_report,
    "get_dq_failures": get_dq_failures,
    "get_lineage": get_lineage,
}


def call(name: str, args: dict | None = None) -> Any:
    if name not in FUNCS:
        raise ValueError(f"未知工具：{name}")
    return FUNCS[name](**(args or {}))

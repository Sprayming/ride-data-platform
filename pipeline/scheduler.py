"""最小调度器：按 DAG 依赖顺序跑 dwd → dws → ads。

不做分布式、不做重试队列，只保证：
1. 依赖顺序正确（拓扑序）
2. 同一 dt 可重复跑（每层内部先删后插）
3. 每次跑批写 meta_job_run，首次跑批登记血缘
"""

from __future__ import annotations

from datetime import date, timedelta

from . import dq, etl_ads, etl_dwd, etl_dws
from .db import connect, now

JOBS = {
    "dwd": {
        "layer": "DWD",
        "deps": [],
        "fn": etl_dwd.run_dt,
        "edges": [
            ("ods_order", "dwd_order_detail", "去重 + 补城市/司机/券维度 + 派生标记"),
            ("ods_coupon", "dwd_coupon_usage", "按 coupon_id 去重 + 核销标记"),
            ("ods_driver", "dwd_driver_dim", "司机维表全量覆盖"),
        ],
    },
    "dws": {
        "layer": "DWS",
        "deps": ["dwd"],
        "fn": etl_dws.run_dt,
        "edges": [
            ("dwd_order_detail", "dws_city_day", "按城市×日聚合"),
            ("dwd_order_detail", "dws_driver_day", "按司机×日聚合"),
            ("dwd_coupon_usage", "dws_coupon_day", "按券类型×日聚合"),
        ],
    },
    "ads": {
        "layer": "ADS",
        "deps": ["dws"],
        "fn": etl_ads.run_dt,
        "edges": [
            ("dws_city_day", "ads_city_day_metric", "计算 8 个指标（宽表）"),
            ("dws_driver_day", "ads_driver_day_metric", "司机维度指标"),
            ("dws_coupon_day", "ads_coupon_day_metric", "券维度指标"),
        ],
    },
}


def topo_order(target: str) -> list[str]:
    order: list[str] = []
    seen: set[str] = set()

    def visit(name: str) -> None:
        if name in seen:
            return
        for dep in JOBS[name]["deps"]:
            visit(dep)
        seen.add(name)
        order.append(name)

    visit(target)
    return order


def _register_lineage(conn, name: str) -> None:
    for upstream, downstream, desc in JOBS[name]["edges"]:
        conn.execute(
            """
            INSERT OR IGNORE INTO meta_lineage_edge
                (upstream_table, downstream_table, job_id, transform_desc, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (upstream, downstream, f"build_{name}", desc, now()),
        )


def run_dt(dt: str, target: str = "ads", verbose_dq: bool = False) -> None:
    conn = connect()
    try:
        for name in topo_order(target):
            with conn:
                rows = JOBS[name]["fn"](conn, dt)
                _register_lineage(conn, name)
            print(f"  {dt}  {name.upper():4s}  {rows:>7,} 行")

            # DWD 之后跑行级质量规则；不通过则不再往下游走
            if name == "dwd":
                with conn:
                    ok = dq.check_dwd(conn, dt, verbose=verbose_dq)
                if not ok:
                    raise RuntimeError(f"{dt} DWD 质量门禁阻断，停止下游加工")

            # DWS 之后对账，不一致同样阻断
            if name == "dws" and target == "ads":
                with conn:
                    ok = dq.check_reconcile(conn, dt, verbose=verbose_dq)
                if not ok:
                    raise RuntimeError(f"{dt} 对账失败，停止 ADS 加工")
    finally:
        conn.close()


def run_range(start: str, end: str, target: str = "ads", verbose_dq: bool = False) -> None:
    cur = date.fromisoformat(start)
    stop = date.fromisoformat(end)
    days = 0
    while cur <= stop:
        run_dt(cur.isoformat(), target, verbose_dq)
        days += 1
        cur += timedelta(days=1)
    print(f"\n完成 {days} 天，目标层 {target.upper()}")

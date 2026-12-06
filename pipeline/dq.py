"""数据质量门禁。

两类判定：
1. 行级隔离：命中 block 规则的坏行，在 DWD 里 is_valid=0，不进入 DWS/ADS。
2. 分区阻断：坏行占比超过阈值（默认 5%）或对账不一致，整批不往下游走。

9 条规则 + 1 条分区闸门，结果全部落 meta_dq_result。
"""

from __future__ import annotations

from .db import now

# 行级规则：sql 统计"违规行数"
DWD_RULES = [
    {
        "code": "PK_UNIQUE",
        "desc": "ODS 订单主键重复（DWD 去重处理）",
        "severity": "warn",
        "sql": "SELECT COUNT(*) FROM (SELECT order_id FROM ods_order WHERE dt=? GROUP BY order_id HAVING COUNT(*)>1)",
    },
    {
        "code": "AMOUNT_NON_NEG",
        "desc": "实付金额为负",
        "severity": "block",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND pay_amount < 0",
    },
    {
        "code": "AMOUNT_RELATION",
        "desc": "实付金额大于订单金额",
        "severity": "block",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND pay_amount > order_amount",
    },
    {
        "code": "STATUS_ENUM",
        "desc": "订单状态不在枚举内",
        "severity": "block",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND order_status NOT IN ('completed','cancelled','refunded','created')",
    },
    {
        "code": "COMPLETED_HAS_FINISH",
        "desc": "完成单缺少完成时间",
        "severity": "block",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND order_status='completed' AND finished_ts IS NULL",
    },
    {
        "code": "CANCEL_NO_PAY",
        "desc": "取消单存在实付金额",
        "severity": "block",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND order_status='cancelled' AND pay_amount > 0",
    },
    {
        "code": "FK_EXISTS",
        "desc": "司机不在维表中",
        "severity": "warn",
        "sql": "SELECT COUNT(*) FROM dwd_order_detail o LEFT JOIN dwd_driver_dim d ON o.driver_id=d.driver_id WHERE o.dt=? AND d.driver_id IS NULL",
    },
]

# 分区阻断阈值：坏行占比超过它才拦整批
QUARANTINE_THRESHOLD = 0.05
# 行数波动阈值（相对前 4 周同星期均值，避开周末/节假日的周期性误报）
ROW_SHIFT_THRESHOLD = 0.25


def _scalar(conn, sql: str, params=()) -> float:
    row = conn.execute(sql, params).fetchone()
    return row[0] if row and row[0] is not None else 0


def _save(conn, table, dt, code, severity, passed, value, threshold, detail) -> None:
    conn.execute(
        """
        INSERT INTO meta_dq_result
            (table_name, dt, rule_code, severity, passed, metric_value, threshold, detail, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (table, dt, code, severity, 1 if passed else 0, float(value), str(threshold), detail, now()),
    )


def check_dwd(conn, dt: str, verbose: bool = False) -> bool:
    """跑 DWD 层规则。返回 True 表示分区可继续，False 表示阻断。"""
    # 同一 dt 重跑时覆盖旧结果，保证幂等
    conn.execute("DELETE FROM meta_dq_result WHERE dt=? AND table_name='dwd_order_detail'", (dt,))

    total = _scalar(conn, "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=?", (dt,))
    quarantined = _scalar(
        conn, "SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND is_valid=0", (dt,)
    )

    for rule in DWD_RULES:
        n = _scalar(conn, rule["sql"], (dt,))
        passed = n == 0
        _save(conn, "dwd_order_detail", dt, rule["code"], rule["severity"],
              passed, n, "0", rule["desc"])
        if verbose and not passed:
            print(f"      DQ  {rule['code']:22s} {int(n):>5,} 行  ({rule['desc']})")

    # 行数波动：与过去 4 周同星期几的均值比较，避免周末/节假日周期性误报
    prev_avg = _scalar(conn, """
        SELECT AVG(c) FROM (
            SELECT COUNT(*) AS c FROM dwd_order_detail
            WHERE dt < ? AND strftime('%w', dt) = strftime('%w', ?)
            GROUP BY dt ORDER BY dt DESC LIMIT 4
        )
    """, (dt, dt))
    shift = 0.0 if not prev_avg else abs(total - prev_avg) / prev_avg
    _save(conn, "dwd_order_detail", dt, "ROW_COUNT_SHIFT", "warn",
          shift <= ROW_SHIFT_THRESHOLD, round(shift, 4), ROW_SHIFT_THRESHOLD,
          f"当日 {int(total):,} 行，前 4 周同星期均值 {int(prev_avg):,} 行")

    # 分区闸门：以 DWD 实际隔离比例为准（规则间会重叠，不能简单相加）
    ratio = (quarantined / total) if total else 0.0
    blocked = ratio > QUARANTINE_THRESHOLD
    _save(conn, "dwd_order_detail", dt, "PARTITION_GATE", "block",
          not blocked, round(ratio, 6), QUARANTINE_THRESHOLD,
          f"隔离 {int(quarantined):,}/{int(total):,} 行 ({ratio:.4%})")

    if blocked or verbose:
        print(f"    {dt}  质量: 隔离 {int(quarantined):,}/{int(total):,} 行 "
              f"({ratio:.3%})  {'通过' if not blocked else '阻断!'}")
    return not blocked


def check_reconcile(conn, dt: str, verbose: bool = False) -> bool:
    """对账：DWS 汇总必须等于 DWD 明细重算值。"""
    conn.execute("DELETE FROM meta_dq_result WHERE dt=? AND table_name='dws_city_day'", (dt,))
    pairs = [
        ("completed_orders", """
            SELECT COALESCE(SUM(completed_orders),0) FROM dws_city_day WHERE dt=?
        """, """
            SELECT COUNT(*) FROM dwd_order_detail WHERE dt=? AND is_completed=1 AND is_valid=1
        """),
        ("gmv", """
            SELECT ROUND(COALESCE(SUM(gmv),0),2) FROM dws_city_day WHERE dt=?
        """, """
            SELECT ROUND(COALESCE(SUM(pay_amount),0),2) FROM dwd_order_detail
            WHERE dt=? AND is_completed=1 AND is_valid=1
        """),
    ]
    ok = True
    for name, dws_sql, dwd_sql in pairs:
        dws_val = _scalar(conn, dws_sql, (dt,))
        dwd_val = _scalar(conn, dwd_sql, (dt,))
        same = abs(dws_val - dwd_val) < 0.01
        ok = ok and same
        _save(conn, "dws_city_day", dt, f"RECONCILE_{name.upper()}", "block",
              same, dws_val, dwd_val, f"DWS={dws_val} DWD={dwd_val}")
        if verbose:
            print(f"    {dt}  对账 {name:16s} DWS={dws_val:<14,.2f} DWD={dwd_val:<14,.2f} "
                  f"{'一致' if same else '不一致!'}")
    return ok


def report(conn, dt: str | None = None) -> None:
    where = "WHERE dt = ?" if dt else ""
    params = (dt,) if dt else ()
    print("\n=== 质量规则汇总 ===")
    rows = conn.execute(
        f"""
        SELECT rule_code, severity,
               SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END) AS failed_days,
               SUM(metric_value) AS total_value
        FROM meta_dq_result {where}
        GROUP BY rule_code, severity ORDER BY severity DESC, rule_code
        """,
        params,
    ).fetchall()
    print(f"  {'规则':<24}{'级别':<8}{'失败天数':>8}{'累计值':>14}")
    for r in rows:
        print(f"  {r['rule_code']:<24}{r['severity']:<8}{r['failed_days']:>8}{r['total_value']:>14,.2f}")

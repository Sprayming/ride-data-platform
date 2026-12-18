"""质量值班 Agent：巡检最新一天的真实数据质量，生成值班简报与处置建议。

用法：
    python -m agent.quality_watch
    python -m agent.quality_watch --dt 2026-10-11 --no-llm --json
"""

from __future__ import annotations

import argparse
import html
import json
from datetime import datetime, timedelta
from pathlib import Path

from pipeline.db import connect

from . import llm

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "dashboard" / "reports"

# 近 30 天失败占比达到该比例，视为常态基线，不再计入新增异常
BASELINE_RATIO = 0.5
# 指标值高于历史失败峰值该比例时，即使规则是常态也重新视为新增异常
BASELINE_DELTA = 0.2

REAL_DQ_TABLES = (
    "dwd_bill_recon",
    "dwd_capacity_day",
    "dwd_card_revenue",
    "dwd_coupon_day",
    "dwd_coupon_driver",
    "dwd_driver_assessment",
    "dwd_fin_completion",
    "dwd_hourly",
    "dwd_marketing",
    "dwd_order_funnel",
    "dwd_goods_order",
    "dwd_card_refund",
)

RULE_HINTS = {
    "DUP_BATCH": "多批次属源结构（增量+非增量），按批次 SUM 已兼容，作为已知基线记录",
    "DUP_TYPE": "同类型多行但金额不同，先确认是否为子批次；金额完全相同才是真重复",
    "DUP_EXACT": "同类型且金额完全相同的真重复，会双算，需去重后重跑",
    "NEG_": "出现负数，回溯 ODS 源表与 Excel 列映射",
    "ORDER_COUNT_REVERSE": "漏斗环节倒挂，检查采集口径",
    "HOUR_COMPLETED_GT_ANSWERED": "分时完单大于应答，检查分时采集或口径",
    "FIN_ZERO_ORDER": "有 GMV 但完单为 0，检查完单列是否取错",
    "FIN_RAW_GT_ORDERS": "当日完单列大于完单量，疑似取成了完单司机数",
    "MKT_REWARD_GT_GMV": "奖励金额大于 GMV，检查活动补贴列",
    "PARTITION_GATE": "无效行占比超阈值，下游已阻断；先修源数据再重跑",
    "GOODS_FREE_ZONE_FREIGHT": "江浙沪包邮订单出现运费，检查运费规则与收货省份映射",
    "GOODS_REMOTE_NO_FREIGHT": "偏远地区订单运费为 0，检查省份是否被误判成包邮区",
    "GOODS_MISSING_LOGISTICS": "实物订单缺物流单号，检查发货回传是否漏单",
    "GOODS_VIRTUAL_ITEM": "虚拟权益商品混进实物订单表，检查商品品类映射",
    "REFUND_CARD_REDEEMED": "已核销权益卡被通过退款，违反「核销后不可退」，需回滚该退款单",
    "REFUND_GT_BUY": "退款金额超过购卡金额，检查退款金额取值",
}


def _owner_job(table: str) -> str:
    if table.startswith("dwd_"):
        return "real_dwd_build_dt"
    if table.startswith("dws_"):
        return "real_dws_build_dt"
    if table.startswith("ads_"):
        return "real_ads_build_dt"
    return "real_ods_load"


def _hint(rule: str) -> str:
    for key, hint in RULE_HINTS.items():
        if key in rule:
            return hint
    return "查看失败明细与对应 ODS 源表"


def _latest_dt(conn) -> str:
    placeholders = ",".join("?" * len(REAL_DQ_TABLES))
    row = conn.execute(
        f"SELECT MAX(dt) FROM meta_dq_result WHERE table_name IN ({placeholders})",
        REAL_DQ_TABLES,
    ).fetchone()
    return row[0] or ""


def _load(conn, dt: str):
    placeholders = ",".join("?" * len(REAL_DQ_TABLES))
    rules = [
        dict(row)
        for row in conn.execute(
            f"""SELECT table_name, dt, rule_code, severity, passed,
                       metric_value, threshold, detail
                FROM meta_dq_result
                WHERE dt = ? AND table_name IN ({placeholders})
                ORDER BY CASE severity WHEN 'block' THEN 0 ELSE 1 END,
                         passed, table_name, rule_code""",
            (dt, *REAL_DQ_TABLES),
        )
    ]
    trend = [
        dict(row)
        for row in conn.execute(
            f"""SELECT dt,
                       SUM(CASE WHEN passed = 0 AND severity != 'info' THEN 1 ELSE 0 END)
                           AS failed,
                       SUM(CASE WHEN passed = 0 AND severity = 'block' THEN 1 ELSE 0 END)
                           AS block_failed,
                       SUM(CASE WHEN passed = 0 AND severity = 'info' THEN 1 ELSE 0 END)
                           AS baseline_failed
                FROM meta_dq_result
                WHERE table_name IN ({placeholders}) AND dt <= ?
                GROUP BY dt ORDER BY dt DESC LIMIT 14""",
            (*REAL_DQ_TABLES, dt),
        )
    ]
    return rules, trend


def _history(conn, target: str, days: int = 30) -> dict[str, dict]:
    """近 N 天各规则的失败频率与峰值，用于区分常态基线和新增异常。"""
    placeholders = ",".join("?" * len(REAL_DQ_TABLES))
    # 起始日期在 Python 侧算好再绑定，避免 SQLite 的 date(?, '-N day') 写法在 MySQL 上不兼容
    try:
        start = (datetime.strptime(target, "%Y-%m-%d") - timedelta(days=days)).strftime("%Y-%m-%d")
    except ValueError:
        start = target
    rows = conn.execute(
        f"""SELECT rule_code, COUNT(*) AS days,
                   SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END) AS failed_days,
                   MAX(CASE WHEN passed = 0 THEN metric_value END) AS max_value
            FROM meta_dq_result
            WHERE table_name IN ({placeholders})
              AND dt <= ? AND dt >= ?
            GROUP BY rule_code""",
        (*REAL_DQ_TABLES, target, start),
    )
    return {row["rule_code"]: dict(row) for row in rows}


def _llm_enrich(report: dict, failed: list[dict]) -> None:
    cfg = llm.config()
    if not cfg["available"]:
        raise RuntimeError("未配置 AGENT_OPENAI_API_KEY")
    messages = [
        {
            "role": "system",
            "content": (
                "你是数据质量值班助手。只根据‘新增异常’输出，已知基线无需处置。"
                "用中文输出严格 JSON："
                '{"brief":"3-4 句值班简报，包含日期、检查规则数、新增异常数和主要问题",'
                '"alerts":[{"rule":"规则编码","suggestion":"一句处置建议"}]}。'
                "不要编造数据；没有新增异常就说明巡检通过。"
            ),
        },
        {
            "role": "user",
            "content": json.dumps(
                {
                    "dt": report["dt"],
                    "summary": report["summary"],
                    "baseline_count": len(report.get("baseline", [])),
                    "failed_rules": [
                        {
                            "table": rule["table"],
                            "rule": rule["rule"],
                            "level": rule["level"],
                            "value": rule["value"],
                            "detail": rule["detail"],
                        }
                        for rule in failed[:20]
                    ],
                    "trend": report["trend"][:7],
                },
                ensure_ascii=False,
            ),
        },
    ]
    data = llm.chat_json(messages, max_tokens=800)
    report["brief"] = data.get("brief") or report["brief"]
    by_rule = {
        item.get("rule"): item.get("suggestion")
        for item in data.get("alerts", [])
    }
    for alert in report["alerts"]:
        if by_rule.get(alert["rule"]):
            alert["suggestion"] = by_rule[alert["rule"]]
    report["llm_model"] = cfg["model"]


def inspect_quality(
    dt: str | None = None, use_llm: bool = True, days: int = 14
) -> dict:
    conn = connect()
    try:
        target = dt or _latest_dt(conn)
        if not target:
            raise RuntimeError("没有质量结果，先跑一次质量检查")
        rules, trend = _load(conn, target)
        history = _history(conn, target)
    finally:
        conn.close()

    checked = [rule for rule in rules if rule["severity"] != "info"]
    total = len(checked)
    passed = sum(1 for rule in checked if rule["passed"])
    failed = [rule for rule in checked if not rule["passed"]]
    block_failed = sum(1 for rule in failed if rule["severity"] == "block")
    warn_failed = len(failed) - block_failed

    def _item(rule: dict) -> dict:
        return {
            "level": rule["severity"],
            "table": rule["table_name"],
            "rule": rule["rule_code"],
            "value": rule["metric_value"],
            "detail": rule["detail"],
            "owner_job": _owner_job(rule["table_name"]),
            "suggestion": _hint(rule["rule_code"]),
        }

    alerts: list[dict] = []
    baseline: list[dict] = []
    for rule in failed:
        hist = history.get(rule["rule_code"], {})
        days_seen = hist.get("days") or 0
        failed_days = hist.get("failed_days") or 0
        ratio = failed_days / days_seen if days_seen else 0.0
        peak = hist.get("max_value")
        is_baseline = (
            rule["severity"] == "warn"
            and ratio >= BASELINE_RATIO
            and peak is not None
            and rule["metric_value"] <= peak * (1 + BASELINE_DELTA)
        )
        item = _item(rule)
        if is_baseline:
            item["reason"] = f"近 30 天 {failed_days}/{days_seen} 天出现，属已知基线"
            baseline.append(item)
        else:
            alerts.append(item)

    # severity=info 的规则无论通过与否都只记录，不参与失败率
    for rule in rules:
        if rule["severity"] == "info" and not rule["passed"]:
            item = _item(rule)
            item["reason"] = "常态记录，不计入失败"
            baseline.append(item)

    failed_tables: dict[str, dict] = {}
    for item in alerts:
        table = failed_tables.setdefault(
            item["table"],
            {
                "table": item["table"],
                "owner_job": item["owner_job"],
                "count": 0,
                "rules": [],
            },
        )
        table["count"] += 1
        table["rules"].append(item["rule"])

    summary = {
        "rules": total,
        "passed": passed,
        "failed": len(failed),
        "block_failed": block_failed,
        "warn_failed": warn_failed,
        "new_failures": len(alerts),
        "baseline_failures": len(baseline),
        "pass_rate": round(passed / total, 4) if total else 1.0,
    }
    report = {
        "dt": target,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "summary": summary,
        "failed_tables": list(failed_tables.values()),
        "alerts": alerts,
        "baseline": baseline,
        "trend": trend[:days],
        "brief": "",
    }

    if not alerts:
        extra = f"，{len(baseline)} 条已知基线（不计入失败）" if baseline else ""
        report["brief"] = (
            f"{target} 真实数据质量巡检通过：{total} 条检查规则全部通过{extra}。"
        )
    else:
        report["brief"] = (
            f"{target} 真实数据质量巡检：{total} 条检查规则，{passed} 条通过，"
            f"{len(alerts)} 条新增异常（block {block_failed}、warn {warn_failed}）；"
            f"另有 {len(baseline)} 条已知基线不计入失败。"
            f"优先排查 {alerts[0]['table']}。"
        )

    if use_llm and alerts:
        try:
            _llm_enrich(report, alerts)
        except Exception as exc:
            report["llm_error"] = str(exc)
    return report


def _render_html(report: dict) -> str:
    esc = html.escape
    summary = report["summary"]
    rate = summary["pass_rate"]
    rate_text = f"{rate:.1%}" if isinstance(rate, (int, float)) else "—"

    alerts = "".join(
        f"<tr><td>{'<span class=pill-block>block</span>' if a['level'] == 'block' else '<span class=pill-warn>warn</span>'}</td>"
        f"<td class='mono'>{esc(a['table'])}</td>"
        f"<td class='mono'>{esc(a['rule'])}</td>"
        f"<td class='num'>{esc(str(a['value']))}</td>"
        f"<td class='mono'>{esc(a['owner_job'])}</td>"
        f"<td>{esc(a['suggestion'])}</td></tr>"
        for a in report["alerts"]
    )
    baseline_rows = "".join(
        f"<tr><td><span class=pill-warn>基线</span></td>"
        f"<td class='mono'>{esc(b['table'])}</td>"
        f"<td class='mono'>{esc(b['rule'])}</td>"
        f"<td class='num'>{esc(str(b['value']))}</td>"
        f"<td>{esc(b.get('reason') or b['suggestion'])}</td></tr>"
        for b in report.get("baseline", [])
    )
    trend = "".join(
        f"<tr><td class='mono'>{esc(t['dt'])}</td>"
        f"<td class='num'>{t['failed']}</td>"
        f"<td class='num'>{t['block_failed']}</td>"
        f"<td class='num'>{t.get('baseline_failed', 0)}</td></tr>"
        for t in report["trend"][:7]
    )

    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>质量值班简报 · {esc(report['dt'])}</title>
<style>
:root{{--bg:#0b0f14;--surface:#121820;--surface2:#1a2230;--border:#243040;
--text:#e6edf3;--muted:#8b98a9;--brand:#3ddc97;--amber:#f0b429;--red:#ff6b6b;--blue:#4aa8ff}}
*{{box-sizing:border-box}}
body{{margin:0;background:var(--bg);color:var(--text);
font:14px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}}
main{{max-width:1100px;margin:0 auto;padding:28px 20px 60px}}
h1{{margin:0 0 6px;font-size:24px}}
.sub{{color:var(--muted);font-size:13px;margin-bottom:20px}}
.kpis{{display:flex;gap:12px;flex-wrap:wrap;margin-bottom:20px}}
.kpi{{background:var(--surface);border:1px solid var(--border);
border-radius:10px;padding:14px 18px;min-width:150px}}
.kpi .v{{font-size:22px;font-weight:700;color:var(--brand)}}
.kpi .k{{color:var(--muted);font-size:12px}}
.card{{background:var(--surface);border:1px solid var(--border);
border-radius:10px;padding:16px 18px;margin-bottom:14px}}
.card h3{{margin:0 0 8px;font-size:15px}}
table{{width:100%;border-collapse:collapse;margin-top:6px;font-size:12px}}
th,td{{text-align:left;padding:7px 8px;border-bottom:1px solid var(--border)}}
th{{color:var(--muted);font-weight:500}}
.mono{{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}}
.num{{text-align:right}}
.pill-block{{color:var(--red);border:1px solid var(--red);border-radius:999px;padding:1px 8px;font-size:11px}}
.pill-warn{{color:var(--amber);border:1px solid var(--amber);border-radius:999px;padding:1px 8px;font-size:11px}}
.footer{{color:var(--muted);font-size:12px;margin-top:24px}}
a{{color:var(--blue);text-decoration:none}}
</style></head><body><main>
<h1>质量值班简报</h1>
<div class="sub">{esc(report['dt'])} · 生成于 {esc(report['generated_at'])}
 · <a href="latest.html">返回数据看板</a></div>
<div class="kpis">
  <div class="kpi"><div class="v">{summary['rules']}</div><div class="k">检查规则</div></div>
  <div class="kpi"><div class="v">{rate_text}</div><div class="k">通过率</div></div>
  <div class="kpi"><div class="v" style="color:var(--red)">{summary['new_failures']}</div>
    <div class="k">新增异常</div></div>
  <div class="kpi"><div class="v" style="color:var(--amber)">{summary['baseline_failures']}</div>
    <div class="k">已知基线</div></div>
</div>
<section class="card"><h3>值班结论</h3><p>{esc(report['brief'])}</p></section>
<section class="card"><h3>新增异常与处置建议</h3>
<table><thead><tr><th>级别</th><th>表</th><th>规则</th><th class="num">指标值</th>
<th>归属批次</th><th>建议</th></tr></thead>
<tbody>{alerts or '<tr><td colspan="6">没有新增异常</td></tr>'}</tbody></table></section>
<section class="card"><h3>已知基线（不计入失败）</h3>
<p style="color:var(--muted);font-size:12px;margin:0 0 6px">
多批次等源结构特征，下游按批次汇总已兼容，不再计入失败率。</p>
<table><thead><tr><th>级别</th><th>表</th><th>规则</th><th class="num">指标值</th>
<th>说明</th></tr></thead>
<tbody>{baseline_rows or '<tr><td colspan="5">没有已知基线</td></tr>'}</tbody></table></section>
<section class="card"><h3>近 7 天趋势</h3>
<table><thead><tr><th>日期</th><th class="num">新增失败</th><th class="num">block</th>
<th class="num">已知基线</th></tr></thead>
<tbody>{trend}</tbody></table></section>
<div class="footer">分析模型：{esc(report.get('llm_model') or '规则降级')}</div>
</main></body></html>"""


def write_html(report: dict) -> Path:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    content = _render_html(report)
    target = REPORT_DIR / f"quality_brief_{report['dt']}.html"
    target.write_text(content, encoding="utf-8")
    (REPORT_DIR / "quality_brief_latest.html").write_text(content, encoding="utf-8")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description="质量值班 Agent")
    parser.add_argument("--dt", help="日期 YYYY-MM-DD，默认最新一天")
    parser.add_argument("--no-llm", action="store_true")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--no-html", action="store_true")
    args = parser.parse_args()

    report = inspect_quality(args.dt, use_llm=not args.no_llm)
    if not args.no_html:
        report["report_path"] = str(write_html(report))
        if not args.json:
            print(f"值班简报: {report['report_path']}")
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return
    print(report["brief"])
    for alert in report["alerts"]:
        print(
            f"- [{alert['level']}] {alert['table']} {alert['rule']} "
            f"值={alert['value']} → {alert['suggestion']}"
        )
    if report.get("baseline"):
        print(f"- 已知基线 {len(report['baseline'])} 条（不计入失败）")


if __name__ == "__main__":
    main()

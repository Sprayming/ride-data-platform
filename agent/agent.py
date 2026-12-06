"""数据中台取数/运维 Agent。

有 LLM 时走「计划 → 调工具 → 总结」的小循环；没有 Key 或调用失败时
自动降级为关键词路由，保证离线也能用。
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime
from pathlib import Path

from . import llm, tools

ROOT = Path(__file__).resolve().parents[1]
TRACE_DIR = ROOT / "data" / "agent_trace"
MAX_STEPS = 4

SYSTEM = """你是网约车数据中台的取数/运维助手。
可用工具（JSON schema）：
{specs}

规则：
1. 只输出一个 JSON 对象，不要解释、不要 Markdown。
2. 需要数据时输出 {{"tool":"工具名","args":{{...}}}}；信息足够时输出 {{"final":"中文回答"}}。
3. 最多调用 {max_steps} 次工具；不要编造数据。
4. 回答要引用工具返回的真实数字，并说明数据截止日期。
"""


def _specs_text() -> str:
    return json.dumps(tools.TOOL_SPECS, ensure_ascii=False, indent=2)


def _trim_one(value):
    if isinstance(value, str) and len(value) > 300:
        return value[:300] + "..."
    return value


def _trim(value, limit: int = 40):
    """把工具结果裁成可读的小结构，避免 trace 和 prompt 过长。"""
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            if isinstance(item, list):
                out[key] = [_trim_one(x) for x in item[:limit]]
                if len(item) > limit:
                    out[key].append(f"... 共 {len(item)} 条")
            else:
                out[key] = _trim_one(item)
        return out
    return _trim_one(value)


def _rule_plan(message: str) -> list[tuple[str, dict]]:
    text = message.lower()
    if any(k in text for k in ("质量", "校验", "异常", "规则", "失败")):
        return [("get_dq_report", {}), ("get_dq_failures", {"limit": 5})]
    if any(k in text for k in ("水位", "最新日期", "更新到", "数据到")):
        return [("get_watermark", {})]
    if any(k in text for k in ("跑批", "任务", "加工", "调度", "哪层")):
        return [("get_pipeline_status", {})]
    if any(k in text for k in ("血缘", "上下游", "依赖")):
        return [("get_lineage", {})]
    if any(k in text for k in ("指标", "有哪些", "口径")):
        return [("list_metrics", {})]
    return [("get_watermark", {}), ("get_pipeline_status", {})]


def _run_llm_loop(message: str, max_steps: int, steps: list[dict]) -> str | None:
    messages = [
        {
            "role": "system",
            "content": SYSTEM.format(specs=_specs_text(), max_steps=max_steps),
        },
        {"role": "user", "content": message},
    ]
    for _ in range(max_steps):
        try:
            action = llm.chat_json(messages, max_tokens=500)
        except Exception:
            return None
        if "final" in action:
            return str(action["final"])
        name = action.get("tool")
        if name not in tools.TOOL_SPECS:
            messages.append(
                {"role": "assistant", "content": json.dumps(action, ensure_ascii=False)}
            )
            messages.append(
                {"role": "user", "content": f"工具 {name} 不存在，请从清单里选。"}
            )
            continue
        args = action.get("args") or {}
        started = time.time()
        try:
            result, error = tools.call(name, args), None
        except Exception as exc:
            result, error = None, str(exc)
        steps.append(
            {
                "tool": name,
                "args": args,
                "elapsed_ms": int((time.time() - started) * 1000),
                "error": error,
                "result": _trim(result),
            }
        )
        messages.append(
            {"role": "assistant", "content": json.dumps(action, ensure_ascii=False)}
        )
        messages.append(
            {
                "role": "user",
                "content": "工具结果：\n"
                + json.dumps(
                    {"error": error, "result": _trim(result)},
                    ensure_ascii=False,
                    default=str,
                )[:6000],
            }
        )
    return None


def _rule_answer(steps: list[dict]) -> str:
    parts = []
    for step in steps:
        name = step["tool"]
        result = step.get("result") or {}
        if step.get("error"):
            parts.append(f"- {name} 调用失败：{step['error']}")
            continue
        if name == "get_watermark":
            real = (result.get("datasets") or {}).get("real") or result.get("latest_dt")
            parts.append(f"- 真实数据水位：{real}")
        elif name == "get_pipeline_status":
            layers = result.get("layers", [])
            summary = "，".join(
                f"{layer.get('layer')} {layer.get('job_count')} 个任务"
                for layer in layers
            )
            parts.append(
                f"- 跑批状态：{summary}；质量失败 {result.get('dq_failed', 0)} 条"
            )
        elif name == "get_dq_report":
            rules = result.get("rules", [])
            failed = [rule for rule in rules if rule.get("failed_days")]
            parts.append(f"- 质量规则 {len(rules)} 条，有失败的天数 {len(failed)} 条")
        elif name == "get_dq_failures":
            failures = result.get("failures", [])
            parts.append(f"- 失败明细 {len(failures)} 条")
        elif name == "list_metrics":
            metrics = result.get("metrics", [])
            parts.append(f"- 可用指标 {len(metrics)} 个")
        elif name == "get_lineage":
            edges = result.get("edges", [])
            parts.append(f"- 血缘边 {len(edges)} 条")
    return "根据当前数据：\n" + "\n".join(parts) if parts else "我没有查到可用数据。"


def run_agent(message: str, max_steps: int = MAX_STEPS) -> dict:
    trace_id = uuid.uuid4().hex[:12]
    steps: list[dict] = []
    mode = "llm"
    answer = (
        _run_llm_loop(message, max_steps, steps)
        if llm.config()["available"]
        else None
    )
    if not answer:
        mode = "rule"
        steps.clear()
        for name, args in _rule_plan(message):
            started = time.time()
            try:
                result, error = tools.call(name, args), None
            except Exception as exc:
                result, error = None, str(exc)
            steps.append(
                {
                    "tool": name,
                    "args": args,
                    "elapsed_ms": int((time.time() - started) * 1000),
                    "error": error,
                    "result": _trim(result),
                }
            )
        answer = _rule_answer(steps)

    trace = {
        "trace_id": trace_id,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "message": message,
        "mode": mode,
        "steps": steps,
        "answer": answer,
    }
    TRACE_DIR.mkdir(parents=True, exist_ok=True)
    (TRACE_DIR / f"{trace_id}.json").write_text(
        json.dumps(trace, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with (TRACE_DIR.parent / "agent_trace.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(trace, ensure_ascii=False) + "\n")

    return {
        "trace_id": trace_id,
        "mode": mode,
        "answer": answer,
        "tool_calls": steps,
    }

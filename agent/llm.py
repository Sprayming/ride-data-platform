"""最小 LLM 客户端：OpenAI 兼容 /chat/completions，纯标准库。

优先读环境变量；否则尝试项目内或同级项目的 course.env。
没有 Key 时 available=False，调用方自动走规则降级。
"""

from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_PLACEHOLDER = {"", "你的模型平台 Key", "your-api-key", "YOUR_API_KEY"}
_loaded = False


def _load_env() -> None:
    global _loaded
    if _loaded:
        return
    _loaded = True
    candidates = [
        os.getenv("AGENT_COURSE_ENV"),
        str(ROOT / "course.env"),
        str(ROOT.parent / "driver-coupon-refund-agent" / "course.env"),
    ]
    for raw in candidates:
        if not raw:
            continue
        path = Path(raw).expanduser()
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("\"'"))
        break


def config() -> dict:
    _load_env()
    key = (os.getenv("AGENT_OPENAI_API_KEY") or "").strip()
    return {
        "api_key": key,
        "base_url": (
            os.getenv("AGENT_OPENAI_BASE_URL") or "https://api.siliconflow.cn/v1"
        ).rstrip("/"),
        "model": (
            os.getenv("AGENT_OPENAI_MODEL")
            or os.getenv("AGENT_CLASSIFIER_MODEL")
            or "Qwen/Qwen3-8B"
        ),
        "available": key not in _PLACEHOLDER,
    }


def strip_fence(text: str) -> str:
    text = text.strip()
    if not text.startswith("```"):
        return text
    lines = text.splitlines()
    if lines and lines[0].startswith("```"):
        lines = lines[1:]
    if lines and lines[-1].strip() == "```":
        lines = lines[:-1]
    return "\n".join(lines).strip()


def chat(messages: list[dict], *, temperature: float = 0, max_tokens: int = 700) -> str:
    cfg = config()
    if not cfg["available"]:
        raise RuntimeError("未配置 AGENT_OPENAI_API_KEY")
    payload = {
        "model": cfg["model"],
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    if "siliconflow.cn" in cfg["base_url"]:
        payload["enable_thinking"] = False
    request = urllib.request.Request(
        f"{cfg['base_url']}/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {cfg['api_key']}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        body = json.loads(response.read().decode("utf-8"))
    return body["choices"][0]["message"]["content"]


def chat_json(messages: list[dict], *, max_tokens: int = 700) -> dict:
    data = json.loads(strip_fence(chat(messages, temperature=0, max_tokens=max_tokens)))
    if not isinstance(data, dict):
        raise RuntimeError("模型返回不是 JSON 对象")
    return data

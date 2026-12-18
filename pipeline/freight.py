"""实物商品运费规则：江浙沪包邮、偏远地区加价。

规则单独放在 conf/freight_rule.json，代码只做「省份 → 运费区」和
「重量 → 运费」两步计算，方便运营改价不改代码。

口径：
- 运费按「收货省份」判定，与订单归属的业务城市无关；
- 江浙沪（上海/江苏/浙江）包邮，运费恒为 0，任何非 0 运费都是脏数据；
- 偏远地区（新疆/西藏/青海/内蒙古/宁夏/甘肃/海南）首重加价，运费必须 > 0；
- 续重按整公斤向上取整。
"""

from __future__ import annotations

import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONF = ROOT / "conf" / "freight_rule.json"

# 省级行政区后缀，归一化时按长度从长到短剥离
_SUFFIXES = (
    "维吾尔自治区", "壮族自治区", "回族自治区", "特别行政区", "自治区", "省", "市",
)

_cache: dict | None = None


def load_rules(path: str | Path | None = None) -> dict:
    global _cache
    if path is None and _cache is not None:
        return _cache
    data = json.loads(Path(path or CONF).read_text(encoding="utf-8"))
    if path is None:
        _cache = data
    return data


def normalize_province(value: str | None) -> str:
    """「浙江省」「内蒙古自治区」→「浙江」「内蒙古」。"""
    s = str(value or "").strip().replace(" ", "")
    for suffix in _SUFFIXES:
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    return s


def zone_of(province: str | None) -> str:
    """省份 → free / remote / standard。未知省份按标准运费处理。"""
    rules = load_rules()
    name = normalize_province(province)
    if name in {normalize_province(p) for p in rules["free_provinces"]}:
        return "free"
    if name in {normalize_province(p) for p in rules["remote_provinces"]}:
        return "remote"
    return "standard"


def calc_freight(province: str | None, weight_g: float | None) -> tuple[str, float]:
    """返回 (运费区, 运费)。包邮区恒为 0。"""
    rules = load_rules()["rules"]
    zone = zone_of(province)
    rule = rules[zone]
    if zone == "free":
        return zone, 0.0
    first = float(rule.get("first_weight_kg", 1.0))
    per_kg = float(rule.get("per_kg", 0.0))
    base = float(rule.get("base_fee", 0.0))
    weight_kg = max(float(weight_g or 0), 0.0) / 1000.0
    extra_kg = max(0, math.ceil(weight_kg - first))
    return zone, round(base + extra_kg * per_kg, 2)


def describe() -> dict:
    """给接口/文档用的规则摘要。"""
    data = load_rules()
    return {
        "version": data["version"],
        "updated_at": data["updated_at"],
        "free_provinces": data["free_provinces"],
        "remote_provinces": data["remote_provinces"],
        "rules": data["rules"],
    }

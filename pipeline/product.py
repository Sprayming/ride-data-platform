"""商品目录：把「商品名」映射成品类。

权益卡与实物商品在同一个商城售卖，但加工口径完全不同：
- 虚拟权益：无物流、核销即消耗、核销后不可退；
- 实物商品：必须发货、按收货省份收运费（江浙沪包邮）、七天无理由。

映射规则写死在 conf/product_category.json，避免品类判断散落在 SQL 里。
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONF = ROOT / "conf" / "product_category.json"

_cache: dict | None = None


def load_catalog(path: str | Path | None = None) -> dict:
    global _cache
    if path is None and _cache is not None:
        return _cache
    data = json.loads(Path(path or CONF).read_text(encoding="utf-8"))
    if path is None:
        _cache = data
    return data


def classify(product_name: str | None) -> dict:
    """商品名 → {category, sub_category, need_logistics, unit_price, weight_g}。

    匹配顺序：priority 高的规则优先，同优先级取最长关键字；
    都不命中时落到 default（虚拟权益的免佣卡）。
    """
    data = load_catalog()
    name = str(product_name or "")
    best: dict | None = None
    best_key: tuple[int, int] = (-1, -1)
    for rule in data["rules"]:
        priority = int(rule.get("priority", 0))
        for keyword in rule["match"]:
            if not keyword or keyword not in name:
                continue
            key = (priority, len(keyword))
            if key > best_key:
                best, best_key = rule, key
    picked = best or data["default"]
    category = picked["category"]
    meta = data["categories"].get(category, {})
    return {
        "category": category,
        "sub_category": picked.get("sub_category") or meta.get("name") or "其他",
        "need_logistics": 1 if meta.get("need_logistics") else 0,
        "unit_price": picked.get("unit_price"),
        "weight_g": picked.get("weight_g"),
    }


def physical_skus() -> list[dict]:
    """实物 SKU 清单，供造数与商品维表使用。"""
    data = load_catalog()
    out: list[dict] = []
    seen: set[str] = set()
    for rule in data["rules"]:
        if rule["category"] != "physical":
            continue
        sub = rule["sub_category"]
        if sub in seen:
            continue
        seen.add(sub)
        out.append(
            {
                "sub_category": sub,
                "unit_price": float(rule.get("unit_price") or 0),
                "weight_g": float(rule.get("weight_g") or 0),
            }
        )
    return out

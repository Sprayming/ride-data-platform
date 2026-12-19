"""生成实物商品订单与权益卡退款申请（商城）。

真实 Excel 只覆盖权益卡与出行运营数据，没有任何实物商品与物流字段。
这里按「真实城市日 × 真实买家」造两份事实：
- ods_goods_order：买家购买玻璃水/毛巾/手机支架/机油的订单，收货省份决定运费区；
- ods_card_refund：权益卡退款申请，已核销的申请一律拒绝（核销后不可退）。

原则与 driver_gen 一致：只借真实维度（品牌×城市×日、买家 id、城市 GMV 量级），
金额与规则由代码生成，data_source 明确标注为合成，不冒充源表。

用法：
    python -m pipeline.real.run gen-goods
    python -m pipeline.real.run gen-goods --start 2026-08-01 --end 2026-08-31
"""

from __future__ import annotations

import hashlib
from typing import Iterable

from .. import freight, product
from ..db import now

SEED = "goods-2026"
# 收货地分布：本地（业务城市所在省）45%、江浙沪 20%、偏远 15%、其他 20%
LOCAL_RATIO, FREE_RATIO, REMOTE_RATIO = 45, 65, 80

SKU_MIX = [
    # (实物子类, 累计概率上限) —— 仅旧 4 SKU 配置时兜底，正常按 heat 权重选
    ("玻璃水", 38),
    ("毛巾", 62),
    ("手机支架", 84),
    ("机油", 100),
]

CITY_PROVINCE = {
    "太原市": "山西", "临沂市": "山东", "哈尔滨市": "黑龙江", "唐山市": "河北",
    "天津市": "天津", "威海市": "山东", "柳州市": "广西", "沈阳市": "辽宁",
    "洛阳市": "河南", "清远市": "广东", "温州市": "浙江", "滨州市": "山东",
    "烟台市": "山东", "福州市": "福建", "肇庆市": "广东", "赤峰市": "内蒙古",
    "重庆市": "重庆", "龙岩市": "福建", "呼和浩特市": "内蒙古", "大同市": "山西",
    "成都市": "四川", "枣庄市": "山东", "梅州市": "广东", "梧州市": "广西",
    "楚雄彝族自治州": "云南", "济宁市": "山东", "潍坊市": "山东", "聊城市": "山东",
    "莆田市": "福建", "遵义市": "贵州", "金华市": "浙江", "韶关市": "广东",
    "承德市": "河北",
}

PROVINCE_CITY = {
    "北京": "北京市", "天津": "天津市", "上海": "上海市", "重庆": "重庆市",
    "河北": "石家庄市", "山西": "太原市", "辽宁": "沈阳市", "吉林": "长春市",
    "黑龙江": "哈尔滨市", "江苏": "南京市", "浙江": "杭州市", "安徽": "合肥市",
    "福建": "福州市", "江西": "南昌市", "山东": "济南市", "河南": "郑州市",
    "湖北": "武汉市", "湖南": "长沙市", "广东": "广州市", "广西": "南宁市",
    "海南": "海口市", "四川": "成都市", "贵州": "贵阳市", "云南": "昆明市",
    "西藏": "拉萨市", "陕西": "西安市", "甘肃": "兰州市", "青海": "西宁市",
    "宁夏": "银川市", "新疆": "乌鲁木齐市", "内蒙古": "呼和浩特市",
}

STANDARD_PROVINCES = [
    "河北", "山西", "辽宁", "吉林", "黑龙江", "安徽", "福建", "江西", "山东",
    "河南", "湖北", "湖南", "广东", "广西", "四川", "贵州", "云南", "陕西", "北京",
    "天津", "重庆",
]

COLS_GOODS = [
    "order_id", "dt", "brand", "city_name", "driver_id", "product_id", "product_name",
    "category", "sub_category", "qty", "unit_price", "goods_amount", "freight_amount",
    "freight_zone", "receiver_province", "receiver_city", "logistics_no",
    "order_status", "refund_amount", "created_at", "data_source", "loaded_at",
]

COLS_REFUND = [
    "refund_id", "dt", "brand", "city_name", "driver_id", "product_id", "product_name",
    "buy_amount", "redeem_orders", "refund_amount", "status", "reject_reason",
    "applied_at", "handled_at", "data_source", "loaded_at",
]


def _h(*parts: object) -> int:
    raw = "|".join([SEED, *[str(p) for p in parts]])
    return int(hashlib.md5(raw.encode("utf-8")).hexdigest()[:12], 16)


def _pick(items: Iterable, h: int):
    items = list(items)
    return items[h % len(items)]


_PRODUCTS: list[dict] | None = None


def physical_products() -> list[dict]:
    global _PRODUCTS
    if _PRODUCTS is None:
        _PRODUCTS = [
            {
                "product_id": sku["sku_id"],
                "product_name": sku["product_name"],
                "sub_category": sku["sub_category"],
                "unit_price": sku["unit_price"],
                "weight_g": sku["weight_g"],
                "heat": sku["heat"],
            }
            for sku in product.physical_skus()
        ]
    return _PRODUCTS


def sync_dim_product(conn) -> int:
    """用商品目录刷新维表：实物来自配置，权益卡来自真实卡券表。"""
    stamp = now()
    rows: list[tuple] = []
    for sku in physical_products():
        rows.append(
            (sku["product_id"], sku["product_name"], "physical", sku["sub_category"],
             1, sku["unit_price"], sku["weight_g"], "catalog", stamp)
        )

    for row in conn.execute(
        """
        SELECT product_id, product_name FROM ods_coupon_day
        WHERE product_id IS NOT NULL AND product_name IS NOT NULL
        GROUP BY product_id, product_name
        """
    ).fetchall():
        info = product.classify(row["product_name"])
        if info["category"] != "virtual":
            continue
        rows.append(
            (row["product_id"], row["product_name"], "virtual", info["sub_category"],
             0, None, None, "ods_coupon_day", stamp)
        )

    conn.execute("DELETE FROM dim_product")
    conn.executemany(
        """
        INSERT INTO dim_product
            (product_id, product_name, category, sub_category, need_logistics,
             unit_price, weight_g, data_source, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    return len(rows)


def _drivers_of(conn, dt: str, city_name: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT DISTINCT driver_id FROM ods_driver_assessment
        WHERE dt = ? AND city_name = ? ORDER BY driver_id
        """,
        (dt, city_name),
    ).fetchall()
    return [r[0] for r in rows]


def _receiver_province(order_key: tuple, local_province: str) -> str:
    h = _h(*order_key, "province") % 100
    if h < LOCAL_RATIO:
        return local_province
    if h < FREE_RATIO:
        return _pick(freight.load_rules()["free_provinces"], _h(*order_key, "free"))
    if h < REMOTE_RATIO:
        return _pick(freight.load_rules()["remote_provinces"], _h(*order_key, "remote"))
    return _pick(STANDARD_PROVINCES, _h(*order_key, "std"))


def _sku_for(order_key: tuple) -> dict:
    """按 SKU 热度加权选品：热销（玻璃水/毛巾/支架/机油）权重高，长尾权重点 1。"""
    skus = physical_products()
    if len(skus) <= len(SKU_MIX):
        threshold = _h(*order_key, "sku") % 100
        sub = SKU_MIX[-1][0]
        for name, upper in SKU_MIX:
            if threshold < upper:
                sub = name
                break
        for sku in skus:
            if sku["sub_category"] == sub:
                return sku
        return skus[0]
    total = sum(s["heat"] for s in skus)
    threshold = _h(*order_key, "sku") % total
    acc = 0
    for sku in skus:
        acc += sku["heat"]
        if threshold < acc:
            return sku
    return skus[0]


def _build_goods_order(dt: str, brand: str, city_name: str, driver_id: str, idx: int) -> tuple:
    key = (dt, brand, city_name, idx)
    sku = _sku_for(key)
    qty = _pick([1, 1, 1, 2, 2, 3], _h(*key, "qty"))
    unit_price = sku["unit_price"]
    goods_amount = round(unit_price * qty, 2)

    province = _receiver_province(key, CITY_PROVINCE.get(city_name, "山东"))
    zone, fee = freight.calc_freight(province, sku["weight_g"] * qty)

    status_roll = _h(*key, "status") % 100
    if status_roll < 86:
        status, refund = "completed", 0.0
    elif status_roll < 93:
        status, refund = "refunded", goods_amount
    else:
        status, refund = "cancelled", 0.0

    # 只有已发货的订单才有物流单号；取消单未出库
    logistics_no = None
    if status != "cancelled":
        logistics_no = f"SF{_h(*key, 'logistics') % 10 ** 12:012d}"

    order_id = f"GO{dt.replace('-', '')}{_h(*key, 'oid') % 10 ** 8:08d}"
    created = f"{dt} {_h(*key, 'ts') % 24:02d}:{_h(*key, 'ts2') % 60:02d}:00"
    return (
        order_id, dt, brand, city_name, driver_id,
        sku["product_id"], sku["product_name"], "physical", sku["sub_category"],
        qty, unit_price, goods_amount, fee, zone, province,
        PROVINCE_CITY.get(province, ""), logistics_no, status, refund,
        created, "synthetic_goods", now(),
    )


def _build_card_refunds(conn, dt: str, brand: str, city_name: str) -> list[tuple]:
    """权益卡退款申请：已核销 → 拒绝退款；未核销 → 通过。"""
    rows = conn.execute(
        """
        SELECT buyer_id, product_id, product_name, buy_amount, redeem_orders
        FROM ods_coupon_buyer
        WHERE dt = ? AND city_name = ? AND brand = ?
          AND COALESCE(buy_amount, 0) > 0
        ORDER BY load_id LIMIT 40
        """,
        (dt, city_name, brand),
    ).fetchall()
    if not rows:
        return []

    count = 1 + _h(dt, brand, city_name, "refundcnt") % 3
    out = []
    for i in range(count):
        row = _pick(rows, _h(dt, brand, city_name, "refund", i))
        redeemed = float(row["redeem_orders"] or 0)
        buy = round(float(row["buy_amount"] or 0), 2)
        if redeemed > 0:
            status, amount, reason = "rejected", 0.0, "CARD_REDEEMED_NOT_REFUNDABLE"
        else:
            status, amount, reason = "approved", buy, None
        applied = f"{dt} {_h(dt, city_name, i, 'ah') % 12 + 9:02d}:{_h(dt, city_name, i, 'am') % 60:02d}:00"
        handled = f"{dt} {_h(dt, city_name, i, 'hh') % 12 + 9:02d}:{_h(dt, city_name, i, 'hm') % 60:02d}:00"
        out.append(
            (
                f"RF{dt.replace('-', '')}{_h(dt, city_name, i, 'rid') % 10 ** 8:08d}",
                dt, brand, city_name, row["buyer_id"], row["product_id"],
                row["product_name"], buy, redeemed, amount, status, reason,
                applied, handled, "synthetic_card_refund", now(),
            )
        )
    return out


def generate(conn, start: str | None = None, end: str | None = None) -> dict:
    """按真实城市日生成实物订单与权益卡退款申请，重复执行幂等。"""
    where = ["1 = 1"]
    params: list = []
    if start:
        where.append("dt >= ?")
        params.append(start)
    if end:
        where.append("dt <= ?")
        params.append(end)
    city_days = conn.execute(
        f"""
        SELECT dt, brand, city_name FROM ads_city_day
        WHERE {' AND '.join(where)}
        GROUP BY dt, brand, city_name ORDER BY dt, brand, city_name
        """,
        tuple(params),
    ).fetchall()
    if not city_days:
        raise SystemExit("没有可用的城市日，请先跑完单源加工")

    conn.execute("DELETE FROM ods_goods_order WHERE data_source = 'synthetic_goods'")
    conn.execute("DELETE FROM ods_card_refund WHERE data_source = 'synthetic_card_refund'")

    goods_rows: list[tuple] = []
    refund_rows: list[tuple] = []
    for cd in city_days:
        dt, brand, city_name = cd["dt"], cd["brand"], cd["city_name"]
        drivers = _drivers_of(conn, dt, city_name)
        if not drivers:
            continue
        n = 1 + _h(dt, brand, city_name, "ordercnt") % 4
        for i in range(n):
            driver_id = _pick(drivers, _h(dt, brand, city_name, i, "drv"))
            goods_rows.append(_build_goods_order(dt, brand, city_name, driver_id, i))
        refund_rows.extend(_build_card_refunds(conn, dt, brand, city_name))

    with conn:
        n_products = sync_dim_product(conn)
        conn.executemany(
            f"INSERT INTO ods_goods_order ({','.join(COLS_GOODS)})"
            f" VALUES ({','.join('?' * len(COLS_GOODS))})",
            goods_rows,
        )
        conn.executemany(
            f"INSERT INTO ods_card_refund ({','.join(COLS_REFUND)})"
            f" VALUES ({','.join('?' * len(COLS_REFUND))})",
            refund_rows,
        )

    zones: dict[str, int] = {}
    for row in goods_rows:
        zones[row[13]] = zones.get(row[13], 0) + 1
    return {
        "city_days": len(city_days),
        "goods_orders": len(goods_rows),
        "card_refunds": len(refund_rows),
        "approved": sum(1 for r in refund_rows if r[10] == "approved"),
        "products": n_products,
        "zones": zones,
        "dates": sorted({cd["dt"] for cd in city_days}),
    }

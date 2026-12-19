"""司机商城接口：商品目录、运费试算、下单查单、售后客服转发。

数据全部来自现成表，不新增加工：
- 实物商品：`dim_product`（103 条）+ `dwd_goods_order` 聚合累计销量；
- 虚拟权益：`dim_product.sub_category` 归并为 4 个 SKU，参考价取
  `ods_coupon_buyer` 按 `pipeline.product.classify` 归类后的 AVG(buy_amount)；
- 运费：`pipeline.freight.calc_freight`，规则在 conf/freight_rule.json；
- 售后客服：转发到另一个项目 ecom-after-sale-agent 的 POST /api/chat。

下单落 `data/mall_orders.json`（该目录已被 .gitignore 忽略），不写主库：
商城前端只是演示入口，订单不参与中台口径计算，避免污染 ODS。
"""

from __future__ import annotations

import json
import os
import random
import socket
import threading
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

from fastapi import APIRouter, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from pipeline import freight, product
from pipeline.db import connect

ROOT = Path(__file__).resolve().parent.parent
ORDERS_FILE = ROOT / "data" / "mall_orders.json"

router = APIRouter(prefix="/api/mall", tags=["mall"])

BRAND = {"name": "驰行商城", "subtitle": "司机专享 · 权益卡与汽车周边"}

# 虚拟权益按 dim_product.sub_category 归并成 4 个 SKU，顺序固定（贵的在前）
_VIRTUAL_SUBS = ("免佣卡", "飞涨卡", "周卡", "月卡")
_VIRTUAL_SKU_IDS = {sub: f"VIR{idx + 1:03d}" for idx, sub in enumerate(_VIRTUAL_SUBS)}

# dim_product 的实物 sub_category 是细类（玻璃水/毛巾/机油…），
# 六类汽车周边是运营口径的大类，映射写在这里，保证一个 SKU 只落一个类目。
_GROUP_OF_SUB = {
    "清洁养护": (
        "玻璃水", "毛巾", "洗车液", "轮胎光亮剂", "轮毂清洁剂", "虫胶去除剂",
        "柏油清洗剂", "内饰清洁剂", "真皮护理剂", "表板蜡", "镀晶", "车漆镀膜",
        "玻璃镀膜", "除雾剂", "防雨剂", "空调清洗剂", "发动机清洗剂", "燃油宝",
        "积碳清除剂", "除味炭包", "车载香薰", "轮毂刷",
    ),
    "车内用品": (
        "座椅套", "方向盘套", "脚垫", "后备箱垫", "头枕", "腰靠", "颈枕",
        "遮阳挡", "车载垃圾桶", "收纳箱", "座椅缝隙收纳", "车载挂钩",
        "车载纸巾盒", "车载抱枕被", "车载保温杯", "车载按摩靠垫", "车载眼镜架",
        "车载雨伞", "儿童安全座椅", "车载宠物垫", "停车号码牌",
    ),
    "电子电器": (
        "车载冰箱", "车载电热杯", "车载加湿器", "车载空气净化器", "手机支架",
        "车载充电器", "数据线", "无线充电支架", "行车记录仪", "ETC设备支架",
        "倒车影像", "车载吸尘器", "车载充气泵", "车载逆变器", "蓝牙接收器",
        "车载音响", "车载氛围灯", "OBD诊断仪", "胎压监测", "应急电源", "车载电风扇",
    ),
    "安全应急": (
        "三角警示牌", "反光背心", "灭火器", "拖车绳", "搭电线", "破窗锤",
        "急救包", "千斤顶", "工具箱", "拖车钩", "保险丝套装",
    ),
    "轮胎轮毂": (
        "轮胎", "备胎罩", "轮毂盖", "气门嘴", "轮毂螺栓", "平衡块",
        "轮胎修补工具", "轮胎防滑垫", "补胎液", "胎压计", "防滑链",
    ),
    "维修保养": (
        "机油", "机油滤芯", "空气滤芯", "空调滤芯", "汽油滤芯", "刹车油",
        "防冻液", "雨刮器", "火花塞",
    ),
}

_SUB_TO_GROUP = {sub: group for group, subs in _GROUP_OF_SUB.items() for sub in subs}

# 前端省份下拉用；pipeline.freight 会剥掉「省/自治区」等后缀再判区
PROVINCES = [
    "北京", "天津", "河北", "山西", "内蒙古", "辽宁", "吉林", "黑龙江",
    "上海", "江苏", "浙江", "安徽", "福建", "江西", "山东", "河南",
    "湖北", "湖南", "广东", "广西", "海南", "重庆", "四川", "贵州",
    "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆", "台湾",
    "香港", "澳门",
]

_ORDERS_LOCK = threading.Lock()


# ===========================================================================
# 商品
# ===========================================================================


def _sales_by_sku() -> dict[str, int]:
    """实物 SKU 累计销量：dwd_goods_order 按 product_id 求和，没有订单的记 0。"""
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT product_id, SUM(qty) AS sales FROM dwd_goods_order"
            " GROUP BY product_id"
        ).fetchall()
    finally:
        conn.close()
    return {str(row["product_id"]): int(row["sales"] or 0) for row in rows}


def _physical_items() -> list[dict]:
    sales = _sales_by_sku()
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT product_id, product_name, category, sub_category,"
            " need_logistics, unit_price, weight_g"
            " FROM dim_product WHERE category = 'physical' ORDER BY product_id"
        ).fetchall()
    finally:
        conn.close()

    items = [
        {
            "sku_id": str(row["product_id"]),
            "name": row["product_name"] or str(row["product_id"]),
            "category": "physical",
            "sub_category": row["sub_category"] or "其他",
            "group": _SUB_TO_GROUP.get(row["sub_category"] or "", "其他"),
            "price": round(float(row["unit_price"] or 0), 2),
            "weight_g": int(float(row["weight_g"] or 0)),
            "need_logistics": 1,
            "sales": sales.get(str(row["product_id"]), 0),
            "product_cnt": 1,
        }
        for row in rows
    ]
    items.sort(key=lambda item: (-item["sales"], item["sku_id"]))
    return items


def _virtual_items() -> list[dict]:
    """虚拟权益 4 个 SKU：商品 id 数来自 dim_product，参考价/已购人次来自买家明细。"""
    conn = connect()
    try:
        cnt_rows = conn.execute(
            "SELECT sub_category, COUNT(*) AS cnt FROM dim_product"
            " WHERE category = 'virtual' GROUP BY sub_category"
        ).fetchall()
        price_rows = conn.execute(
            "SELECT product_name, COUNT(*) AS buyers, AVG(buy_amount) AS avg_amount"
            " FROM ods_coupon_buyer WHERE buy_amount IS NOT NULL"
            " GROUP BY product_name"
        ).fetchall()
    finally:
        conn.close()

    product_cnt = {row["sub_category"]: int(row["cnt"] or 0) for row in cnt_rows}

    # 卡券分天里 1.3 万个商品名先归类，再按子类求加权平均，避免长尾商品名拉偏参考价
    bucket: dict[str, dict[str, float]] = {sub: {"buyers": 0.0, "amount": 0.0} for sub in _VIRTUAL_SUBS}
    for row in price_rows:
        classified = product.classify(row["product_name"])
        if classified["category"] != "virtual":
            continue
        sub = classified["sub_category"]
        if sub not in bucket:
            continue
        buyers = int(row["buyers"] or 0)
        bucket[sub]["buyers"] += buyers
        bucket[sub]["amount"] += float(row["avg_amount"] or 0) * buyers

    items = []
    for sub in _VIRTUAL_SUBS:
        buyers = int(bucket[sub]["buyers"])
        price = round(bucket[sub]["amount"] / buyers, 1) if buyers else None
        items.append(
            {
                "sku_id": _VIRTUAL_SKU_IDS[sub],
                "name": sub,
                "category": "virtual",
                "sub_category": sub,
                "group": "虚拟权益",
                "price": price,
                "weight_g": 0,
                "need_logistics": 0,
                "sales": buyers,
                "product_cnt": product_cnt.get(sub, 0),
            }
        )
    return items


def _sku_count() -> dict[str, int]:
    items = _physical_items()
    virtual = _virtual_items()
    return {
        "virtual": len(virtual),
        "physical": len(items),
        "total": len(virtual) + len(items),
    }


@router.get("/products")
def mall_products(
    category: str = Query("all", description="all / virtual / physical / 六大类名 / 子类名"),
    q: str = Query("", description="按商品名或二级品类模糊搜索"),
    limit: int = Query(60, ge=1, le=200),
) -> dict:
    """商品列表：虚拟权益在前、实物按累计销量降序。"""

    key = (category or "all").strip()
    keyword = (q or "").strip()

    if key in ("", "all"):
        items = _virtual_items() + _physical_items()
    elif key in ("virtual", "虚拟权益"):
        items = _virtual_items()
    elif key in _VIRTUAL_SUBS:
        items = [item for item in _virtual_items() if item["sub_category"] == key]
    elif key == "physical":
        items = _physical_items()
    elif key in _GROUP_OF_SUB:
        items = [item for item in _physical_items() if item["group"] == key]
    else:
        items = [item for item in _physical_items() if item["sub_category"] == key]

    if keyword:
        items = [
            item for item in items
            if keyword in item["name"] or keyword in item["sub_category"]
        ]

    return {
        "category": key or "all",
        "q": keyword,
        "count": len(items[:limit]),
        "items": items[:limit],
    }


# ===========================================================================
# 运费 / 配置
# ===========================================================================


def _agent_base() -> str:
    return os.getenv("MALL_AGENT_BASE", "http://127.0.0.1:8000").rstrip("/")


def _agent_available(base: str) -> bool:
    """只探端口，不调模型：客服是否可用不该阻塞首屏。"""
    parsed = urlparse(base)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    try:
        with socket.create_connection((host, port), timeout=0.4):
            return True
    except OSError:
        return False


def _freight_summary(rules: dict) -> str:
    free = "/".join(rules["free_provinces"])
    remote = "/".join(rules["remote_provinces"])
    std = rules["rules"]["standard"]
    far = rules["rules"]["remote"]
    return (
        f"江浙沪（{free}）包邮；"
        f"偏远地区（{remote}）首重 {far['base_fee']:g} 元、续重 {far['per_kg']:g} 元/kg；"
        f"其余地区首重 {std['base_fee']:g} 元、续重 {std['per_kg']:g} 元/kg"
    )


@router.get("/freight")
def mall_freight(
    province: str = Query(..., description="收货省份，如 新疆 / 浙江省"),
    weight_g: float = Query(0, ge=0, description="单件净重（克）"),
    qty: int = Query(1, ge=1, le=99, description="件数"),
) -> dict:
    rules = freight.describe()
    zone, fee = freight.calc_freight(province, weight_g * qty)
    return {
        "province": province,
        "zone": zone,
        "fee": fee,
        "weight_g": round(weight_g * qty, 2),
        "free_provinces": rules["free_provinces"],
        "remote_provinces": rules["remote_provinces"],
    }


@router.get("/config")
def mall_config() -> dict:
    rules = freight.describe()
    base = _agent_base()
    return {
        "brand": {
            **BRAND,
            "notice": "权益卡核销后不可退；实物商品七天无理由，退款只退商品金额",
        },
        "free_provinces": rules["free_provinces"],
        "remote_provinces": rules["remote_provinces"],
        "freight": {
            "version": rules["version"],
            "updated_at": rules["updated_at"],
            "rules": rules["rules"],
            "summary": _freight_summary(rules),
        },
        "sku_count": _sku_count(),
        "provinces": PROVINCES,
        "agent": {"available": _agent_available(base), "base": base},
    }


# ===========================================================================
# 下单 / 查单
# ===========================================================================


class OrderItem(BaseModel):
    sku_id: str
    qty: int = Field(1, ge=1, le=99)


class OrderRequest(BaseModel):
    buyer_name: str
    phone: str
    province: str
    city: str = ""
    items: list[OrderItem]


def _load_orders() -> list[dict]:
    if not ORDERS_FILE.is_file():
        return []
    try:
        data = json.loads(ORDERS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    orders = data.get("orders") if isinstance(data, dict) else None
    return orders if isinstance(orders, list) else []


def _save_orders(orders: list[dict]) -> None:
    ORDERS_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = ORDERS_FILE.with_suffix(".json.tmp")
    tmp.write_text(
        json.dumps({"orders": orders}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    os.replace(tmp, ORDERS_FILE)


def _physical_sku(sku_id: str) -> dict | None:
    conn = connect()
    try:
        row = conn.execute(
            "SELECT product_id, product_name, category, sub_category,"
            " unit_price, weight_g FROM dim_product WHERE product_id = ?",
            (sku_id,),
        ).fetchone()
    finally:
        conn.close()
    return dict(row) if row is not None else None


@router.post("/orders")
def mall_create_order(payload: OrderRequest) -> dict:
    """只允许实物 SKU 下单；价格与重量一律以服务端维表为准，不信任前端传值。"""

    buyer_name = (payload.buyer_name or "").strip()
    phone = (payload.phone or "").strip()
    province = (payload.province or "").strip()
    if not payload.items:
        raise HTTPException(status_code=400, detail="购物车是空的，请先选择商品")
    if not buyer_name:
        raise HTTPException(status_code=400, detail="请填写收货人")
    if not phone:
        raise HTTPException(status_code=400, detail="请填写手机号")
    if not province:
        raise HTTPException(status_code=400, detail="请选择收货省份")

    lines: list[dict] = []
    goods_amount = 0.0
    weight_total = 0.0
    for item in payload.items:
        if item.sku_id in _VIRTUAL_SKU_IDS.values():
            raise HTTPException(status_code=400, detail="权益卡请在城市端购买")
        sku = _physical_sku(item.sku_id)
        if sku is None:
            raise HTTPException(status_code=400, detail=f"未知商品：{item.sku_id}")
        if sku["category"] != "physical":
            raise HTTPException(status_code=400, detail="权益卡请在城市端购买")

        unit_price = float(sku["unit_price"] or 0)
        weight_g = float(sku["weight_g"] or 0)
        goods_amount += unit_price * item.qty
        weight_total += weight_g * item.qty
        lines.append(
            {
                "sku_id": sku["product_id"],
                "name": sku["product_name"],
                "sub_category": sku["sub_category"],
                "qty": item.qty,
                "unit_price": round(unit_price, 2),
                "weight_g": int(weight_g),
                "amount": round(unit_price * item.qty, 2),
            }
        )

    zone, fee = freight.calc_freight(province, weight_total)
    goods_amount = round(goods_amount, 2)
    payable = round(goods_amount + fee, 2)
    order = {
        "order_id": f"MO{datetime.now():%Y%m%d}{random.randint(0, 99999999):08d}",
        "buyer_name": buyer_name,
        "phone": phone,
        "province": province,
        "city": (payload.city or "").strip(),
        "items": lines,
        "goods_amount": goods_amount,
        "weight_g": int(weight_total),
        "freight_zone": zone,
        "freight": round(fee, 2),
        "payable": payable,
        "status": "待发货",
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }

    with _ORDERS_LOCK:
        orders = _load_orders()
        orders.append(order)
        _save_orders(orders)

    return order


@router.get("/orders/{order_id}")
def mall_get_order(order_id: str) -> dict:
    with _ORDERS_LOCK:
        orders = _load_orders()
    for order in orders:
        if order.get("order_id") == order_id:
            return order
    raise HTTPException(status_code=404, detail=f"订单 {order_id} 不存在")


# ===========================================================================
# 售后客服
# ===========================================================================

CHAT_UNAVAILABLE = (
    "售后客服暂时联系不上（Agent 服务未启动）。请稍后重试，"
    "或先在城市端「我的-售后」提交工单，客服会跟进。"
)


class ChatPayload(BaseModel):
    session_id: str
    user_message: str
    buyer_name: str | None = None


def _post_chat(url: str, body: dict) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=90) as response:
        return json.loads(response.read().decode("utf-8"))


@router.post("/chat")
async def mall_chat(payload: ChatPayload) -> dict:
    """转发买家问题给售后 Agent；runtime_* 由服务端补齐，前端传不进来。"""

    message = (payload.user_message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="请输入要咨询的问题")

    body = {
        "session_id": payload.session_id,
        "runtime_user_id": "mall-guest",
        "runtime_role": "buyer",
        "runtime_buyer_name": (payload.buyer_name or "").strip() or "商城访客",
        "user_message": message,
        "debug": False,
        "reasoning_view": "off",
    }
    try:
        # urllib 是阻塞调用，放线程池里，避免堵住事件循环
        data = await run_in_threadpool(_post_chat, _agent_base() + "/chat", body)
    except (urllib.error.URLError, OSError, ValueError):
        raise HTTPException(status_code=503, detail=CHAT_UNAVAILABLE) from None

    return {
        "session_id": data.get("session_id") or payload.session_id,
        "answer": data.get("answer") or "客服没有返回内容，请换个问法再试。",
        "citations": data.get("citations") or [],
    }

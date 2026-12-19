"""合成数据生成器：模拟订单 / 司机 / 券 / 埋点四个上游系统。

产出落在 data/landing/ 下（相当于上游系统导出的落地文件）：
    landing/cities.json
    landing/drivers.jsonl
    landing/orders/dt=YYYY-MM-DD/orders.jsonl
    landing/coupons/dt=YYYY-MM-DD/coupons.jsonl
    landing/events/dt=YYYY-MM-DD/events.jsonl

业务规律：早晚高峰、周末、国庆峰值、城市规模差异、司机等级影响客单价。
脏数据注入：8 类，用于验证 DWD 层的质量门禁。
"""

from __future__ import annotations

import argparse
import json
import random
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = ROOT / "data" / "landing"

# city_id, 名称, 大区, 规模权重, 基础客单价, 城市等级
CITIES = [
    ("BJ", "北京", "华北", 0.22, 45.0, 1),
    ("SH", "上海", "华东", 0.20, 45.0, 1),
    ("SZ", "深圳", "华南", 0.12, 45.0, 1),
    ("GZ", "广州", "华南", 0.11, 38.0, 2),
    ("HZ", "杭州", "华东", 0.10, 38.0, 2),
    ("CD", "成都", "西南", 0.09, 30.0, 2),
    ("WH", "武汉", "华中", 0.08, 30.0, 2),
    ("XA", "西安", "西北", 0.08, 30.0, 2),
]

DRIVER_LEVELS = [("L1", 0.20, 1.00), ("L2", 0.50, 1.15), ("L3", 0.30, 1.30)]

COUPON_TYPES = [
    ("满减券", 0.40, 10.0),
    ("折扣券", 0.25, 15.0),
    ("新客券", 0.15, 20.0),
    ("品类券", 0.20, 5.0),
]

CANCEL_REASONS = ["司机取消", "乘客取消", "超时未接单", "行程冲突"]

# 脏数据注入总量（按设计文档第九节）
DIRTY_COUNTS = {
    "dup_order": None,          # 按订单数 0.5% 计算
    "neg_amount": 50,
    "pay_gt_amount": 50,
    "bad_status": 30,
    "completed_no_finish": 30,
    "cancel_with_pay": 30,
    "bad_driver": 100,
    "coupon_double_use": 20,
}


def daterange(start: date, end: date):
    cur = start
    while cur <= end:
        yield cur
        cur += timedelta(days=1)


def day_factor(d: date) -> float:
    """单日单量系数：周内规律 + 国庆峰值。"""
    if date(2026, 10, 1) <= d <= date(2026, 10, 7):
        return 1.60
    weekday = d.weekday()  # 0 = 周一
    return {0: 0.90, 1: 0.92, 2: 0.95, 3: 1.00, 4: 1.15, 5: 1.28, 6: 1.18}[weekday]


def weighted_choice(rng: random.Random, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


def gen_cities(out: Path) -> None:
    rows = [
        {"city_id": cid, "city_name": name, "region": region, "tier": tier}
        for cid, name, region, _w, _base, tier in CITIES
    ]
    (out / "cities.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def gen_drivers(out: Path, rng: random.Random) -> list[dict]:
    weights = [c[3] for c in CITIES]
    drivers = []
    for i in range(1, 501):
        city = weighted_choice(rng, CITIES, weights)
        level = weighted_choice(rng, DRIVER_LEVELS, [lv[1] for lv in DRIVER_LEVELS])
        register = datetime(2024, 1, 1) + timedelta(
            days=rng.randint(0, 900), hours=rng.randint(0, 23)
        )
        drivers.append(
            {
                "driver_id": f"D{i:04d}",
                "city_id": city[0],
                "driver_level": level[0],
                "register_ts": register.strftime("%Y-%m-%d %H:%M:%S"),
                "status": "active" if rng.random() < 0.95 else "inactive",
                "updated_ts": "2026-08-31 23:59:59",
            }
        )
    with (out / "drivers.jsonl").open("w", encoding="utf-8") as f:
        for row in drivers:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return drivers


def build_dirty_plan(days: list[date], total_orders: int) -> dict[str, list[str]]:
    """把每种脏数据均匀摊到各天，保证总量精确可控。"""
    plan: dict[str, list[str]] = defaultdict(list)
    n_days = len(days)
    for dirty_type, count in DIRTY_COUNTS.items():
        target = int(total_orders * 0.005) if dirty_type == "dup_order" else count
        for i in range(target):
            plan[days[i * n_days // target].isoformat()].append(dirty_type)
    return plan


def order_id_for(d: date, seq: int) -> str:
    return f"O{d:%Y%m%d}{seq:06d}"


def gen_orders_for_day(
    d: date, rng: random.Random, drivers_by_city: dict[str, list[dict]]
) -> list[dict]:
    """生成一天订单（含从订单派生出的券）。券单独返回由调用方处理。"""
    base = 2200
    count = max(1, int(base * day_factor(d) * rng.lognormvariate(0, 0.12)))
    weights = [c[3] for c in CITIES]

    orders = []
    for seq in range(1, count + 1):
        city = weighted_choice(rng, CITIES, weights)
        city_id = city[0]
        base_fare = city[4]
        pool = drivers_by_city.get(city_id) or []
        if not pool:
            continue
        driver = rng.choice(pool)
        level_factor = next(lv[2] for lv in DRIVER_LEVELS if lv[0] == driver["driver_level"])

        amount = round(base_fare * level_factor * rng.lognormvariate(0, 0.30), 2)
        roll = rng.random()
        if roll < 0.87:
            status = "completed"
        elif roll < 0.97:
            status = "cancelled"
        else:
            status = "refunded"

        hour = rng.choices(
            range(24),
            weights=[
                1, 1, 1, 1, 1, 2, 4, 8, 12, 9, 6, 6,
                7, 6, 5, 5, 7, 10, 13, 12, 9, 7, 5, 3,
            ],
            k=1,
        )[0]
        created = datetime.combine(d, time(hour, rng.randint(0, 59), rng.randint(0, 59)))
        finished = None
        cancel_reason = None
        discount = 0.0
        pay = 0.0

        if status == "completed":
            finished = created + timedelta(minutes=rng.randint(8, 75))
            discount = round(rng.choice([0.0, 2.0, 5.0, 8.0]), 2)
            pay = round(max(0.0, amount - discount), 2)
        elif status == "cancelled":
            cancel_reason = rng.choice(CANCEL_REASONS)
        else:  # refunded：先支付后全额退款
            finished = created + timedelta(minutes=rng.randint(5, 60))
            pay = amount

        orders.append(
            {
                "order_id": order_id_for(d, seq),
                "city_id": city_id,
                "driver_id": driver["driver_id"],
                "passenger_id": f"P{rng.randint(1, 60000):05d}",
                "coupon_id": None,
                "order_status": status,
                "order_amount": amount,
                "discount_amount": discount,
                "pay_amount": pay,
                "created_ts": created.strftime("%Y-%m-%d %H:%M:%S"),
                "finished_ts": finished.strftime("%Y-%m-%d %H:%M:%S") if finished else None,
                "cancel_reason": cancel_reason,
                "updated_ts": (finished or (created + timedelta(minutes=2))).strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
                "dt": d.isoformat(),
            }
        )
    return orders


def attach_coupons(orders: list[dict], rng: random.Random, d: date) -> list[dict]:
    """约 25% 的订单使用券，返回券实例行。"""
    coupons = []
    type_names = [c[0] for c in COUPON_TYPES]
    type_weights = [c[1] for c in COUPON_TYPES]
    face_map = {c[0]: c[2] for c in COUPON_TYPES}

    seq = 0
    for order in orders:
        if rng.random() >= 0.25:
            continue
        seq += 1
        ctype = weighted_choice(rng, type_names, type_weights)
        face = face_map[ctype]
        # 券在用户下单时发放，归属日 = 订单日，保证按 dt 分区聚合时口径一致
        issued = datetime.strptime(order["created_ts"], "%Y-%m-%d %H:%M:%S")
        used_ts = None
        status = "issued"
        if order["order_status"] == "completed" and rng.random() < 0.70:
            used_ts = order["finished_ts"]
            status = "used"
            order["coupon_id"] = f"C{d:%Y%m%d}{seq:05d}"
            order["discount_amount"] = round(
                min(face, order["order_amount"]), 2
            )
            order["pay_amount"] = round(
                max(0.0, order["order_amount"] - order["discount_amount"]), 2
            )
        elif order["order_status"] == "cancelled":
            status = "expired"

        coupons.append(
            {
                "coupon_id": f"C{d:%Y%m%d}{seq:05d}",
                "city_id": order["city_id"],
                "coupon_type": ctype,
                "face_value": face,
                "issued_ts": issued.strftime("%Y-%m-%d %H:%M:%S"),
                "used_ts": used_ts,
                "used_order_id": order["order_id"] if used_ts else None,
                "status": status,
                "updated_ts": (used_ts or issued.strftime("%Y-%m-%d %H:%M:%S")),
                "dt": d.isoformat(),
            }
        )
    return coupons


def apply_dirty(orders: list[dict], coupons: list[dict], kinds: list[str], rng: random.Random) -> None:
    """就地注入脏数据。"""
    if not orders:
        return
    for kind in kinds:
        idx = rng.randrange(len(orders))
        order = orders[idx]
        if kind == "dup_order":
            dup = dict(order)
            dup["pay_amount"] = round((dup["pay_amount"] or 0) + 1.0, 2)
            dup["updated_ts"] = "2026-12-01 00:00:01"
            orders.append(dup)
        elif kind == "neg_amount":
            order["pay_amount"] = -round(abs(order["pay_amount"] or 10.0), 2)
        elif kind == "pay_gt_amount":
            order["order_amount"] = 10.0
            order["discount_amount"] = 0.0
            order["pay_amount"] = 12.0
        elif kind == "bad_status":
            order["order_status"] = rng.choice(["unknow", "UNKNOWN", ""])
        elif kind == "completed_no_finish":
            order["order_status"] = "completed"
            order["finished_ts"] = None
        elif kind == "cancel_with_pay":
            order["order_status"] = "cancelled"
            order["pay_amount"] = 12.5
            order["cancel_reason"] = "乘客取消"
        elif kind == "bad_driver":
            order["driver_id"] = f"D9{rng.randint(1, 9999):04d}"
        elif kind == "coupon_double_use":
            used = [c for c in coupons if c["used_ts"]]
            if not used:
                continue
            src = rng.choice(used)
            dup = dict(src)
            dup["used_ts"] = "2026-12-01 00:00:02"
            dup["updated_ts"] = dup["used_ts"]
            coupons.append(dup)


def gen_events(orders: list[dict], rng: random.Random, d: date) -> list[dict]:
    events = []
    for order in orders:
        base = {
            "order_id": order["order_id"],
            "driver_id": order["driver_id"],
            "city_id": order["city_id"],
            "dt": d.isoformat(),
        }
        events.append(
            {
                "event_id": f"E{d:%Y%m%d}{len(events):08d}",
                "event_type": "order_created",
                "ts": order["created_ts"],
                "payload": json.dumps({"source": "passenger_app"}),
                **base,
            }
        )
        terminal = {
            "completed": "order_finished",
            "cancelled": "order_cancelled",
            "refunded": "order_refunded",
        }.get(order["order_status"])
        if terminal:
            events.append(
                {
                    "event_id": f"E{d:%Y%m%d}{len(events):08d}",
                    "event_type": terminal,
                    "ts": order["finished_ts"] or order["updated_ts"],
                    "payload": json.dumps({"source": "dispatch_system"}),
                    **base,
                }
            )
    return events


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="生成电商数据中台合成数据")
    parser.add_argument("--start", default="2026-09-01")
    parser.add_argument("--end", default="2026-11-30")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    days = list(daterange(start, end))

    rng = random.Random(args.seed)

    print(f"[1/3] 生成城市与司机  {start} ~ {end}")
    gen_cities(out)
    drivers = gen_drivers(out, rng)
    drivers_by_city: dict[str, list[dict]] = defaultdict(list)
    for drv in drivers:
        if drv["status"] == "active":
            drivers_by_city[drv["city_id"]].append(drv)

    # 先按日均量估算总量，用于分配重复订单的注入数量
    est_total = int(sum(2200 * day_factor(d) for d in days) * 1.0)
    dirty_plan = build_dirty_plan(days, est_total)

    total_orders = total_coupons = total_events = 0
    dirty_stats: Counter[str] = Counter()

    print("[2/3] 逐日生成订单 / 券 / 事件")
    for i, d in enumerate(days, 1):
        day_orders = gen_orders_for_day(d, rng, drivers_by_city)
        day_coupons = attach_coupons(day_orders, rng, d)
        kinds = dirty_plan.get(d.isoformat(), [])
        apply_dirty(day_orders, day_coupons, kinds, rng)
        for k in kinds:
            dirty_stats[k] += 1
        day_events = gen_events(day_orders, rng, d)

        write_jsonl(out / "orders" / f"dt={d.isoformat()}" / "orders.jsonl", day_orders)
        write_jsonl(out / "coupons" / f"dt={d.isoformat()}" / "coupons.jsonl", day_coupons)
        write_jsonl(out / "events" / f"dt={d.isoformat()}" / "events.jsonl", day_events)

        total_orders += len(day_orders)
        total_coupons += len(day_coupons)
        total_events += len(day_events)
        if i % 15 == 0 or i == len(days):
            print(f"      {d}  累计订单 {total_orders:,}")

    manifest = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "days": len(days),
        "seed": args.seed,
        "counts": {
            "cities": len(CITIES),
            "drivers": len(drivers),
            "orders": total_orders,
            "coupons": total_coupons,
            "events": total_events,
        },
        "dirty_rows": {k: v for k, v in sorted(dirty_stats.items())},
    }
    (out / "_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print("[3/3] 完成")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

"""生成司机日事实（考核表模板 + 城市日真实总量校准）。

背景：
- 「司机考核数据源.xlsx」是 2024-07 南昌的 10 天模板，城市/时间/司机 ID 都与
  2026-08~10 的真实数据不重合。
- 本模块把它当“司机分布模板”，按每个真实城市日重新分配：
  * 单量、GMV、客单价、平台抽成、总在线时长 → 与 dwd_fin_completion /
    dwd_capacity_day 的真实城市日完全对齐；
  * 券司机用真实 driver_id + 真实 driver_gmv 锚定，保证卡券/核销/收入同一个人；
  * 不足部分用稳定的合成司机 ID 补齐。
- 产物写入 ods_driver_assessment，data_source=synthetic_anchor / synthetic_fill，
  明确标记为合成数据，不冒充源表。
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Iterable

import openpyxl

from ..db import now

TEMPLATE_DEFAULT = Path.home() / "Downloads" / "司机考核数据源.xlsx"
ORDERS_PER_DRIVER = 10.0
SYNTH_POOL_PER_CITY = 600
TAKE_RATE_MAX = 0.60

NAME_POOL = [
    "张伟", "王强", "李军", "刘洋", "陈杰", "杨勇", "赵磊", "黄涛",
    "周鹏", "吴凯", "徐峰", "孙浩", "马超", "朱斌", "胡明", "郭亮",
    "何俊", "高翔", "林峰", "罗斌", "郑毅", "梁辉", "谢军", "宋涛",
]

COLS = [
    "load_id", "dt", "driver_id", "driver_name", "activation_time",
    "operation_status", "city_name", "first_order_time", "last_order_time",
    "supplier", "agent", "fleet_name", "online_hours", "service_hours_ratio",
    "peak_online_ratio", "peak_service_ratio", "answered_orders", "completed_orders",
    "driver_cancel_after_accept", "passenger_cancel_after_accept",
    "cs_cancel_after_accept", "completion_rate", "paid_orders", "passenger_payable",
    "driver_receivable", "reward_amount", "online_days", "completed_days",
    "peak_online_hours", "completion_rate_7d", "data_source", "loaded_at",
]


def _num(v: Any) -> float:
    if v is None or v == "" or v == "-":
        return 0.0
    try:
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return 0.0


def _pct(v: Any) -> float:
    if v is None or v == "-":
        return 0.0
    s = str(v).strip()
    if s.endswith("%"):
        return _num(s[:-1]) / 100.0
    x = _num(s)
    return x / 100.0 if x > 1 else x


def _day(value: Any) -> str:
    return str(value)[:10]


def load_profiles(path: Path) -> dict[str, dict[str, Any]]:
    """读取模板，返回 {日期: {weights, peak_online_ratio, service_ratio}}。"""
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    ws = wb.worksheets[0]
    it = ws.iter_rows(values_only=True)
    header = [str(x).lstrip("\ufeff").strip() for x in next(it)]
    ix = {h: i for i, h in enumerate(header)}

    raw: dict[str, list[dict[str, float]]] = defaultdict(list)
    for row in it:
        orders = _num(row[ix["完单量"]])
        if orders <= 0:
            continue
        raw[_day(row[ix["日期(天)"]])].append({
            "orders": orders,
            "peak_online_ratio": _pct(row[ix["高峰期在线时长占比"]]),
            "service_ratio": _pct(row[ix["服务时长占比"]]),
            "peak_service_ratio": _pct(row[ix["高峰期服务时长占比"]]),
        })

    profiles: dict[str, dict[str, Any]] = {}
    for d, rows in raw.items():
        rows.sort(key=lambda x: x["orders"], reverse=True)
        n = len(rows)
        profiles[d] = {
            "weights": [r["orders"] for r in rows],
            "peak_online_ratio": sum(r["peak_online_ratio"] for r in rows) / n,
            "service_ratio": sum(r["service_ratio"] for r in rows) / n or 1.0,
            "peak_service_ratio": sum(r["peak_service_ratio"] for r in rows) / n,
        }
    return profiles


def _allocate_int(total: int, weights: Iterable[float]) -> list[int]:
    """按权重把整数总量分完，最大余数法。"""
    ws = list(weights)
    if total <= 0 or not ws:
        return [0] * len(ws)
    s = sum(ws)
    if s <= 0:
        base = [0] * len(ws)
        for i in range(total):
            base[i % len(ws)] += 1
        return base
    raw = [total * w / s for w in ws]
    base = [int(x) for x in raw]
    remain = total - sum(base)
    order = sorted(range(len(raw)), key=lambda i: raw[i] - base[i], reverse=True)
    for i in order[:remain]:
        base[i] += 1
    return base


def _allocate_float(total: float, weights: Iterable[float]) -> list[float]:
    ws = list(weights)
    if total <= 0 or not ws:
        return [0.0] * len(ws)
    s = sum(ws)
    if s <= 0:
        return [total / len(ws)] * len(ws)
    out = [total * w / s for w in ws]
    # 不做逐项四舍五入，最后一项吃掉残差，避免出现负数
    out[-1] = total - sum(out[:-1])
    return out


def _city_days(conn, city: str | None, start: str | None, end: str | None):
    where = ["is_valid = 1"]
    params: list[Any] = []
    if city:
        where.append("city_name = ?")
        params.append(city)
    if start:
        where.append("dt >= ?")
        params.append(start)
    if end:
        where.append("dt <= ?")
        params.append(end)
    return conn.execute(
        f"""
        SELECT city_name, dt,
               SUM(completed_orders) AS orders,
               SUM(driver_gmv) AS gmv,
               SUM(platform_take) AS take
        FROM dwd_fin_completion
        WHERE {' AND '.join(where)}
        GROUP BY city_name, dt
        HAVING SUM(completed_orders) > 0 AND SUM(driver_gmv) > 0
        ORDER BY dt, city_name
        """,
        params,
    ).fetchall()


def _anchor_drivers(conn, city: str, dt: str):
    return conn.execute(
        """
        SELECT driver_id,
               MAX(NULLIF(driver_name, '')) AS driver_name,
               MAX(driver_gmv)              AS gmv,
               SUM(redeem_orders)           AS redeem_orders,
               MAX(online_minutes)          AS online_minutes
        FROM ods_coupon_driver
        WHERE city_name = ? AND dt = ?
        GROUP BY driver_id
        HAVING MAX(driver_gmv) > 0 OR SUM(redeem_orders) > 0
        """,
        (city, dt),
    ).fetchall()


def _capacity(conn, city: str, dt: str) -> float:
    row = conn.execute(
        """
        SELECT COALESCE(SUM(online_hours), 0)
        FROM dwd_capacity_day WHERE city_name = ? AND dt = ? AND is_valid = 1
        """,
        (city, dt),
    ).fetchone()
    return float(row[0] or 0)


def _funnel(conn, city: str, dt: str) -> tuple[int, int, int, int]:
    row = conn.execute(
        """
        SELECT COALESCE(SUM(answered_cnt), 0), COALESCE(SUM(driver_cancel_cnt), 0),
               COALESCE(SUM(passenger_cancel_cnt), 0), COALESCE(SUM(cs_close_cnt), 0)
        FROM dwd_order_funnel WHERE city_name = ? AND dt = ? AND is_valid = 1
        """,
        (city, dt),
    ).fetchone()
    return tuple(int(row[i] or 0) for i in range(4))


def _activation(driver_id: str) -> str:
    h = int(hashlib.md5(driver_id.encode()).hexdigest()[:6], 16)
    d = date(2024, 6, 1) + timedelta(days=h % 600)
    return f"{d.isoformat()} {5 + h % 6:02d}:{h % 60:02d}:00"


def _synthetic_id(city_idx: int, seq: int) -> str:
    return f"9{city_idx:04d}{seq:010d}"


def generate(
    conn,
    city: str | None = None,
    start: str | None = None,
    end: str | None = None,
    template: str | None = None,
) -> dict[str, Any]:
    path = Path(template).expanduser() if template else TEMPLATE_DEFAULT
    if not path.is_file():
        raise SystemExit(f"找不到司机考核模板: {path}")

    profiles = load_profiles(path)
    if not profiles:
        raise SystemExit("模板里没有可用数据")
    profile_days = sorted(profiles)

    city_days = _city_days(conn, city, start, end)
    if not city_days:
        raise SystemExit("没有可生成的城市日，请检查 --city/--start/--end")

    cities = sorted({r["city_name"] for r in conn.execute(
        "SELECT DISTINCT city_name FROM dwd_fin_completion WHERE is_valid = 1"
    )})
    city_idx = {c: i + 1 for i, c in enumerate(cities)}

    # 清理同一范围，保证可重复跑
    where, params = ["1 = 1"], []
    if city:
        where.append("city_name = ?")
        params.append(city)
    if start:
        where.append("dt >= ?")
        params.append(start)
    if end:
        where.append("dt <= ?")
        params.append(end)
    conn.execute(
        f"DELETE FROM ods_driver_assessment WHERE {' AND '.join(where)}", params
    )

    placeholders = ",".join("?" * len(COLS))
    insert_sql = f"INSERT INTO ods_driver_assessment ({','.join(COLS)}) VALUES ({placeholders})"
    stamp = now()
    total_rows = 0
    total_orders = 0.0
    total_gmv = 0.0
    affected: set[str] = set()

    for r in city_days:
        c, dt = r["city_name"], r["dt"]
        O, G, T = float(r["orders"]), float(r["gmv"]), float(r["take"])
        P = G / O
        tr = min(max(T / G, 0.0), TAKE_RATE_MAX)
        affected.add(dt)

        day_idx = date.fromisoformat(dt).toordinal()
        prof = profiles[profile_days[day_idx % len(profile_days)]]
        weights = prof["weights"]
        peak_online_ratio = prof["peak_online_ratio"] or 0.3
        peak_service_ratio = prof["peak_service_ratio"] or 0.25
        service_ratio = prof["service_ratio"] or 1.0

        anchors = []
        for a in _anchor_drivers(conn, c, dt):
            g_ref = max(float(a["gmv"] or 0), 0.0)
            ro = max(int(a["redeem_orders"] or 0), 0)
            if g_ref <= 0 and ro <= 0:
                continue
            # 券明细的 driver_gmv 只代表券相关流水，不能当司机总流水；
            # 用它估算单量，再按城市客单价还原司机总 GMV，保证城市合计精确
            o = max(ro, int(round(g_ref / P))) if g_ref > 0 else ro
            if o <= 0:
                continue
            anchors.append({
                "driver_id": a["driver_id"],
                "name": a["driver_name"] or f"司机{str(a['driver_id'])[-4:]}",
                "gmv": o * P, "orders": o, "redeem_orders": ro,
                "online": max(float(a["online_minutes"] or 0), 0.0) / 60.0,
            })

        # 锚定司机单量最多占城市 95%，超出时向 redeem_orders 回退
        sum_o = sum(x["orders"] for x in anchors)
        if sum_o > O * 0.95:
            floor_o = sum(x["redeem_orders"] for x in anchors)
            room = max(O * 0.95 - floor_o, 0)
            extra = max(sum_o - floor_o, 0)
            ratio = min(room / extra, 1.0) if extra > 0 else 0.0
            for x in anchors:
                x["orders"] = max(
                    x["redeem_orders"],
                    int(round(x["redeem_orders"] + (x["orders"] - x["redeem_orders"]) * ratio)),
                )
                x["gmv"] = x["orders"] * P

        sum_o = sum(x["orders"] for x in anchors)
        o_syn = max(int(round(O)) - sum_o, 0)
        g_syn = o_syn * P

        n_syn = 0
        o_list: list[int] = []
        g_list: list[float] = []
        if o_syn > 0:
            n_syn = int(round(o_syn / ORDERS_PER_DRIVER))
            n_syn = max(1, min(500, n_syn, o_syn))
            ws = [weights[i % len(weights)] for i in range(n_syn)]
            o_list = _allocate_int(o_syn, ws)
            g_list = [o * P for o in o_list]
            # 只处理两位小数带来的残差
            g_list[-1] = round(g_list[-1] + (g_syn - sum(g_list)), 2)

        all_orders = [x["orders"] for x in anchors] + o_list
        all_gmv = [x["gmv"] for x in anchors] + g_list

        # 在线时长：锚定真实券司机时长，剩余按单量分给合成司机
        H = _capacity(conn, c, dt) or O * 0.627
        sum_h = sum(x["online"] for x in anchors)
        if sum_h > H * 0.95 and sum_h > 0:
            scale = H * 0.95 / sum_h
            for x in anchors:
                x["online"] *= scale
            sum_h = H * 0.95
        h_syn_total = max(H - sum_h, 0)
        h_list = _allocate_float(h_syn_total, o_list) if o_list else []
        all_hours = [x["online"] for x in anchors] + h_list

        A, DC, PC, CC = _funnel(conn, c, dt)
        A = max(A, int(O))
        ans_list = _allocate_int(A, all_orders)
        ans_list = [max(ans, o) for ans, o in zip(ans_list, all_orders)]
        dc_list = _allocate_int(DC, all_orders) if DC else [0] * len(all_orders)
        pc_list = _allocate_int(PC, all_orders) if PC else [0] * len(all_orders)
        cc_list = _allocate_int(CC, all_orders) if CC else [0] * len(all_orders)

        seq_offset = (day_idx * 37) % SYNTH_POOL_PER_CITY
        ci = city_idx.get(c, 1)

        rows = []
        for i, a in enumerate(anchors):
            o = all_orders[i]
            g = all_gmv[i]
            recv = round(g * (1 - tr), 2)
            ans = ans_list[i]
            rows.append((
                f"DRV-{dt}-{a['driver_id']}", dt, a["driver_id"], a["name"],
                _activation(a["driver_id"]), "正常", c,
                f"{dt} 06:{i % 60:02d}:00", f"{dt} 21:{i % 60:02d}:00",
                "平台自营", f"{c}运营中心", "-",
                round(all_hours[i], 2), round(service_ratio, 4),
                round(peak_online_ratio, 4), round(peak_service_ratio, 4),
                ans, o, dc_list[i], pc_list[i], cc_list[i],
                round(o / ans, 6) if ans else 0.0, o, round(g, 2), recv, 0.0,
                1 if all_hours[i] > 0 else 0, 1 if o > 0 else 0,
                round(all_hours[i] * peak_online_ratio, 2),
                round(o / ans, 6) if ans else 0.0,
                "synthetic_anchor", stamp,
            ))

        for k in range(n_syn):
            idx = len(anchors) + k
            seq = (seq_offset + k) % SYNTH_POOL_PER_CITY + 1
            driver_id = _synthetic_id(ci, seq)
            o = all_orders[idx]
            g = all_gmv[idx]
            recv = round(g * (1 - tr), 2)
            ans = ans_list[idx]
            rows.append((
                f"DRV-{dt}-{driver_id}", dt, driver_id,
                NAME_POOL[(ci * 17 + seq * 7) % len(NAME_POOL)],
                _activation(driver_id), "正常", c,
                f"{dt} 06:{seq % 60:02d}:00", f"{dt} 21:{seq % 60:02d}:00",
                "平台自营", f"{c}运营中心", "-",
                round(all_hours[idx], 2), round(service_ratio, 4),
                round(peak_online_ratio, 4), round(peak_service_ratio, 4),
                ans, o, dc_list[idx], pc_list[idx], cc_list[idx],
                round(o / ans, 6) if ans else 0.0, o, round(g, 2), recv, 0.0,
                1 if all_hours[idx] > 0 else 0, 1 if o > 0 else 0,
                round(all_hours[idx] * peak_online_ratio, 2),
                round(o / ans, 6) if ans else 0.0,
                "synthetic_fill", stamp,
            ))

        # 行级保留两位小数后，把 GMV / 司机应收残差补到最后一行，
        # 保证城市日 GMV 与平台抽成精确对齐
        if rows:
            gmv_sum = sum(r[23] for r in rows)
            diff_g = round(G - gmv_sum, 2)
            if abs(diff_g) >= 0.01:
                last = list(rows[-1])
                last[23] = round(last[23] + diff_g, 2)
                rows[-1] = tuple(last)

            target_recv = G - T
            recv_sum = sum(r[24] for r in rows)
            diff = round(target_recv - recv_sum, 2)
            if abs(diff) >= 0.01:
                last = list(rows[-1])
                last[24] = round(last[24] + diff, 2)
                rows[-1] = tuple(last)

        conn.executemany(insert_sql, rows)
        total_rows += len(rows)
        total_orders += sum(all_orders)
        total_gmv += sum(all_gmv)

    conn.commit()
    return {
        "rows": total_rows,
        "city_days": len(city_days),
        "dates": sorted(affected),
        "orders": round(total_orders, 2),
        "gmv": round(total_gmv, 2),
        "source": str(path),
    }

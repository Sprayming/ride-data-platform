"""Excel 数据源读取与字段清洗。

源文件是运营同学手工维护的「日常数据看板」，存在三类坑：
1. sheet 名 / 表头带尾随空格和 BOM（「城市活动看板  」「\\ufeff日期(天)」）
2. 数值列里混着 '-' '#N/A' '#DIV/0!' 这类文本
3. 「运力」表有两列同名「每小时收入」，按表头取值会丢列

因此这里统一做：名称归一化 + 按列下标取值 + 表头漂移校验。
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Iterator

from openpyxl import load_workbook

# 逻辑表 → 源 sheet（比较时忽略首尾空格）
SHEETS = {
    "fin": "完单数据源",
    "coupon": "卡券分天",
    "capacity": "运力",
    "bill": "账单对账",
    "order": "订单",
    "hourly": "分时数据源",
    "coupon_driver": "卡券司机明细",
    "marketing": "营销数据源",
    "revenue": "卖卡收入",
}

# 表头校验：按列下标给出「应包含的关键字」，只做漂移告警，不阻断装载
EXPECTED = {
    "fin": ["品牌", "日期", "城市名称", "当日完单", "司机数", "司机当日GMV", "司机当日应收", "单量",
            "总单均TR", "商家单均TR", "总TR"],
    "coupon": [
        "年", "月", "周期", "日期", "城市名称", "品牌名称", "商品id", "商品名称", "生效开始",
        "生效结束", "生效时段", "卡标签", "卡类型", "创建人", "售卡单价", "初始库存", "活动场景",
        "司机等级", "总券后售卡收入", "平台券后售卡收入", "商家券后售卡收入", "代理商券后售卡收入",
        "合作运营商券后售卡收入", "当日购卡人数", "当日购卡率", "当日核销人数", "当日核销率",
        "当日核销订单数", "核销订单GMV", "城市当日GMV", "卡核销GMV占比", "城市B补率",
        "总补贴金额", "平台补贴金额", "商家补贴金额", "宏鹄补贴金额", "代理商补贴金额",
        "合作运营商补贴金额", "活动时段总GMV", "活动日期总GMV", "活动时段补贴率",
        "活动日期补贴率", "含售卡收入",
    ],
    "capacity": [
        "品牌", "年", "月", "周期", "日期", "城市名称", "供应商", "代理商", "峰期在线司机数",
        "峰期有效司机数", "峰期有效司机转化率", "在线司机数", "首次完单司机数", "有效司机数",
        "有效司机转化率", "应答司机数", "完单司机数", "在线时长", "服务时长", "司机完单率",
        "人均在线时长", "服务时长占比", "人均完单量", "每小时完单量", "每小时收入",
    ],
    "bill": [
        "品牌", "年", "月", "是否增量单", "分区日期", "城市", "乘客应收_金额",
        "司机应付_在线司机分成金额", "实时分账_承运人责任险", "乘客应收_春节服务费",
        "乘客应收_动调费", "司机应付_飞涨卡补贴金额",
    ],
    "order": [
        "品牌", "年", "月", "日期", "城市名称", "流量渠道", "订单类型", "乘客发单量",
        "无运力折叠率", "执规考核不达标折叠率", "匹配量", "应答量", "应答率",
        "应答后司机取消量", "应答后司机取消率", "应答后乘客取消量", "应答后乘客取消率",
        "应答后客服关闭订单数", "PK成功率", "成交率", "完单量", "应答后完单率", "GMV", "单均价",
    ],
    "hourly": [
        "品牌", "日期", "城市名称", "小时", "乘客发单量", "折叠率", "匹配量", "匹配率",
        "应答量", "应答率", "完单量", "应答后取消量", "应答后取消率", "成交率",
        "完单司机数", "在线司机数", "服务中司机数", "负载率", "GMV", "在线时长",
    ],
    "coupon_driver": [
        "日期", "城市名称", "品牌名称", "司机id", "司机姓名", "司机脱敏联系方式",
        "司机近30天tsh分层", "商品id", "商品名称", "卡生效开始日期", "卡生效结束日期",
        "卡标签", "卡类型", "创建人", "活动场景", "司机等级", "司机购卡金额",
        "核销订单数", "核销订单司机流水", "在线时长", "高峰在线时长", "核销金额",
        "应答后B取消率", "应答后C取消率", "退款金额",
    ],
    "marketing": [
        "年", "月", "周期", "日期", "品牌名称", "城市名称", "活动id", "活动名称",
        "活动开始时间", "活动结束时间", "奖励模板", "补贴类型", "创建人", "审核人",
        "商家承担比例", "代理商id", "代理商名称", "代理商承担比例", "活动场景", "司机等级",
        "预测b补率", "完成订单数", "总订单GMV", "完单人数", "获奖人数", "获奖率",
        "总奖励金额", "平台补贴金额", "宏鹄补贴金额", "商家补贴金额", "代理商承担金额",
        "合作运营方承担金额",
    ],
    # 卖卡收入表头有重名列（购买人数/核销人数/商家券后售卡收入各出现两次），
    # 因此按下标校验，只要求关键字命中对应位置
    "revenue": [
        "", "周期", "星期", "人均奖励", "人均赚取", "购卡司机GMV占比", "折算日卡", "B补", "钱效",
        "购买人数", "核销人数", "飞涨", "是否周卡", "商家券后售卡收入", "周卡核销ID", "城市",
        "日期", "卡开始售卖日期", "品牌名称", "商品id", "商品名称", "补贴类型", "卡生效开始日期",
        "卡生效结束日期", "生效时间段集合", "卡标签", "卡类型", "创建人", "售卡单价", "初始库存数量",
        "活动场景", "司机等级", "总券后售卡收入", "平台券后售卡收入", "商家券后售卡收入",
        "合作运营商券后售卡收入", "代理商券后售卡收入", "购买人数", "购卡率", "核销人数", "核销率",
        "核销订单数", "核销订单GMV", "总补贴金额", "平台补贴金额", "商家补贴金额", "宏鹄补贴金额",
        "合作运营商补贴金额", "活动时段总GMV", "活动日期总GMV", "活动时段补贴率", "活动日期补贴率",
        "含售卡收入", "卖卡亏损率", "人均券后购卡金额", "人均补贴金额", "人均净b补",
        "人均购卡司机有效期内在线时长",
    ],
}

BAD_TOKENS = {"", "-", "--", "—", "#N/A", "#DIV/0!", "#VALUE!", "#REF!", "N/A", "nan", "None"}


def resolve_excel(path: str | Path | None = None) -> Path:
    """定位源文件：显式入参 > data/raw/*.xlsx > ~/Downloads 下的看板文件。"""
    if path:
        p = Path(path).expanduser()
        if not p.exists():
            raise SystemExit(f"Excel 不存在: {p}")
        return p

    raw_dir = Path(__file__).resolve().parent.parent.parent / "data" / "raw"
    candidates = sorted(raw_dir.glob("*.xlsx")) if raw_dir.exists() else []
    if candidates:
        return candidates[0]

    downloads = Path.home() / "Downloads" / "2026版日常数据看板（8910月）.xlsx"
    if downloads.exists():
        return downloads

    raise SystemExit("找不到数据源，请用 --excel 指定 xlsx 路径")


def open_reader(path: str | Path):
    wb = load_workbook(path, read_only=True, data_only=True)
    by_norm = {str(name).strip(): name for name in wb.sheetnames}
    return wb, by_norm


def iter_sheet(wb, by_norm: dict, logical: str) -> Iterator[tuple[int, tuple]]:
    """产出 (Excel 行号, 值元组)，跳过表头行。"""
    sheet = SHEETS[logical]
    if sheet not in by_norm:
        raise SystemExit(f"缺少 sheet: {sheet}（实际: {list(by_norm)}）")
    ws = wb[by_norm[sheet]]
    it = ws.iter_rows(values_only=True)
    header = next(it, None)
    if header is None:
        return
    _check_header(logical, header)
    for row_no, values in enumerate(it, start=2):
        yield row_no, values


def _norm(v) -> str:
    return str(v).replace("\ufeff", "").strip() if v is not None else ""


def _check_header(logical: str, header: tuple) -> None:
    got = [_norm(h) for h in header]
    expect = EXPECTED[logical]
    for i, key in enumerate(expect):
        if i >= len(got) or key not in got[i]:
            raise SystemExit(
                f"{SHEETS[logical]} 表头漂移：第 {i + 1} 列期望包含「{key}」，实际「{got[i] if i < len(got) else '缺列'}」。"
                "源文件结构已变化，请先更新 pipeline/real/source.py 的列映射。"
            )


def num(v) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "")
    if s in BAD_TOKENS:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def text(v) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def as_date(v) -> str | None:
    """Excel 日期单元格 → YYYY-MM-DD。"""
    if isinstance(v, dt.datetime):
        return v.date().isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    if v is None:
        return None
    s = str(v).strip()
    if not s or s in BAD_TOKENS:
        return None
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return dt.datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def as_int(v) -> int | None:
    f = num(v)
    return int(f) if f is not None else None

"""真实数据链路的命令行入口。

用法：
    python -m pipeline.real.run init
    python -m pipeline.real.run ingest                    # 读取并刷新 ODS
    python -m pipeline.real.run ingest --sheet fin        # 只刷新某一张
    python -m pipeline.real.run build --all               # DWD → DWS → ADS
    python -m pipeline.real.run build --dt 2026-09-01
    python -m pipeline.real.run quality
    python -m pipeline.real.run reconcile
    python -m pipeline.real.run stats
"""

from __future__ import annotations

import argparse

from ..db import connect, init_db
from . import dq, etl, ingest, lineage


def _stats(conn) -> None:
    print("\n=== 真实数据表行数 ===")
    tables = [
        "ods_fin_completion", "ods_coupon_day", "ods_capacity",
        "ods_bill_recon", "ods_order_funnel", "ods_hourly",
        "ods_coupon_driver", "ods_marketing", "ods_card_revenue",
        "ods_driver_assessment",
        "dwd_fin_completion", "dwd_coupon_day", "dwd_capacity_day",
        "dwd_bill_recon", "dwd_order_funnel", "dwd_hourly", "dwd_coupon_driver", "dwd_marketing",
        "dwd_card_revenue", "dwd_driver_assessment",
        "dws_fin_city_day", "dws_coupon_city_day", "dws_capacity_city_day",
        "dws_bill_city_day", "dws_order_city_day", "dws_hourly_city_day",
        "dws_coupon_driver_day", "dws_marketing_city_day", "dws_card_revenue_city_day",
        "dws_driver_assessment_city_day",
        "ads_city_day", "ads_bill_city_day", "ads_order_funnel_day",
        "ads_coupon_driver_day", "ads_marketing_city_day", "ads_card_revenue_city_day",
        "ads_driver_day", "ads_goods_city_day", "ads_card_refund_city_day",
        "ads_mall_category_day",
        "dim_product", "ods_goods_order", "ods_card_refund",
        "dwd_goods_order", "dwd_card_refund", "dws_goods_city_day",
        "dws_card_refund_city_day",
    ]
    for t in tables:
        n = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        print(f"  {t:24s} {n:>10,}")

    row = conn.execute(
        "SELECT MIN(dt), MAX(dt), COUNT(DISTINCT dt) FROM ods_fin_completion"
    ).fetchone()
    print(f"\n  完单源日期范围: {row[0]} ~ {row[1]}，共 {row[2]} 天")
    row = conn.execute(
        "SELECT MIN(dt), MAX(dt), COUNT(DISTINCT dt) FROM ads_city_day"
    ).fetchone()
    print(f"  ADS 日期范围:   {row[0]} ~ {row[1]}，共 {row[2]} 天")


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline.real.run", description="真实数据接入与加工")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="建表")

    p_in = sub.add_parser("ingest", help="Excel → ODS")
    p_in.add_argument("--excel", help="xlsx 路径，默认自动查找")
    p_in.add_argument("--sheet", default="all", choices=["all", *ingest.TABLES],
                      help="只装载某一张表")
    p_in.add_argument("--dry-run", action="store_true", help="只解析预览，不写库")
    p_in.add_argument("--no-backup", action="store_true", help="切换前不备份目标表")
    p_in.add_argument("--allow-empty", action="store_true", help="允许 0 行覆盖")

    p_build = sub.add_parser("build", help="DWD → DWS → ADS")
    p_build.add_argument("--dt", help="只跑某一天")
    p_build.add_argument("--start")
    p_build.add_argument("--end")
    p_build.add_argument("--all", action="store_true", help="跑全部日期（默认行为）")
    p_build.add_argument("--verbose", action="store_true")

    p_q = sub.add_parser("quality", help="查看质量规则汇总")
    p_q.add_argument("--dt")

    p_g = sub.add_parser("gen-driver", help="生成司机日事实（考核表模板 + 城市日校准）")
    p_g.add_argument("--city", help="只生成某个城市，如 临沂市")
    p_g.add_argument("--start", help="起始日期 YYYY-MM-DD")
    p_g.add_argument("--end", help="结束日期 YYYY-MM-DD")
    p_g.add_argument("--template", help="考核表路径，默认 ~/Downloads/司机考核数据源.xlsx")
    p_g.add_argument("--no-build", action="store_true", help="只写 ODS，不跑 DWD/DWS/ADS")

    sub.add_parser("reconcile", help="ODS/DWS/ADS 三层对账")

    p_gg = sub.add_parser("gen-goods", help="生成司机商城实物订单与权益卡退款申请")
    p_gg.add_argument("--start", help="起始日期 YYYY-MM-DD")
    p_gg.add_argument("--end", help="结束日期 YYYY-MM-DD")
    p_gg.add_argument("--no-build", action="store_true", help="只写 ODS，不跑 DWD/DWS/ADS")
    sub.add_parser("lineage", help="登记并查看真实链路血缘")
    sub.add_parser("stats", help="查看各层行数与日期范围")

    args = parser.parse_args()

    if args.command == "init":
        path = init_db()
        conn = connect()
        try:
            with conn:
                added = lineage.register(conn)
        finally:
            conn.close()
        print(f"已初始化: {path}")
        print(f"真实链路血缘已登记: {added} 条新增")
        return

    if args.command == "ingest":
        print(f"装载 Excel: {args.excel or '自动查找'}")
        if args.dry_run:
            for name, item in ingest.preview(args.excel, args.sheet).items():
                print(f"  {name:16s} {item['rows']:>9,} 行  {item['dt_min']} ~ {item['dt_max']}")
            return
        result = ingest.run(
            args.excel, args.sheet,
            backup=not args.no_backup, allow_empty=args.allow_empty,
        )
        conn = connect()
        try:
            with conn:
                added = lineage.register(conn)
        finally:
            conn.close()
        print(f"完成: {result['tables']}")
        if result.get("backup"):
            print(f"备份: {result['backup']}")
        print(f"真实链路血缘登记: {added} 条新增")
        return

    conn = connect()
    try:
        if args.command == "build":
            dts = etl.all_dts(conn)
            if args.dt:
                dts = [args.dt]
            elif args.start and args.end:
                dts = [d for d in dts if args.start <= d <= args.end]
            if not dts:
                raise SystemExit("没有可加工的日期，请先执行 ingest")

            for i, dt in enumerate(dts, 1):
                counts = etl.run_dt(conn, dt)
                ok = dq.check_dt(conn, dt, verbose=args.verbose)
                print(f"  [{i}/{len(dts)}] {dt}  DWD {counts['dwd']:>6,}  "
                      f"DWS {counts['dws']:>5,}  ADS {counts['ads']:>5,}  "
                      f"{'质量通过' if ok else '质量阻断'}")
                if not ok:
                    raise SystemExit(f"{dt} 质量门禁阻断，停止后续加工")

        elif args.command == "gen-driver":
            from . import driver_gen

            res = driver_gen.generate(
                conn, city=args.city, start=args.start, end=args.end,
                template=args.template,
            )
            print(f"  模板: {res['source']}")
            print(f"  生成 {res['rows']:,} 行，覆盖 {res['city_days']:,} 个城市日，"
                  f"{len(res['dates'])} 天")
            print(f"  合计单量 {res['orders']:,.0f}，GMV {res['gmv']:,.2f}")
            if not args.no_build:
                for i, dt in enumerate(res["dates"], 1):
                    counts = etl.run_dt(conn, dt)
                    ok = dq.check_dt(conn, dt)
                    print(f"  [{i}/{len(res['dates'])}] {dt}  DWD {counts['dwd']:>6,}  "
                          f"DWS {counts['dws']:>5,}  ADS {counts['ads']:>5,}  "
                          f"{'质量通过' if ok else '质量阻断'}")
                    if not ok:
                        raise SystemExit(f"{dt} 质量门禁阻断")

        elif args.command == "gen-goods":
            from . import goods_gen

            res = goods_gen.generate(conn, start=args.start, end=args.end)
            zones = " / ".join(f"{k}:{v:,}" for k, v in sorted(res["zones"].items()))
            print(f"  商品维表 {res['products']:,} 个 SKU")
            print(f"  覆盖 {res['city_days']:,} 个城市日，{len(res['dates'])} 天")
            print(f"  实物订单 {res['goods_orders']:,} 笔（{zones}）")
            print(f"  权益卡退款申请 {res['card_refunds']:,} 笔，通过 {res['approved']:,} 笔")
            if not args.no_build:
                for i, dt in enumerate(res["dates"], 1):
                    counts = etl.run_goods_dt(conn, dt)
                    ok = dq.check_dt(conn, dt)
                    print(f"  [{i}/{len(res['dates'])}] {dt}  DWD {counts['dwd']:>6,}  "
                          f"DWS {counts['dws']:>5,}  ADS {counts['ads']:>5,}  "
                          f"{'质量通过' if ok else '质量阻断'}")
                    if not ok:
                        raise SystemExit(f"{dt} 质量门禁阻断")

        elif args.command == "lineage":
            with conn:
                added = lineage.register(conn)
            edges = lineage.list_edges(conn)
            print(f"\n本次新增 {added} 条，真实链路共 {len(edges)} 条血缘边")
            for edge in edges:
                print(
                    f"  {edge['upstream_table']:24s} -> {edge['downstream_table']:32s}"
                    f" [{edge['job_id']}] {edge['transform_desc']}"
                )

        elif args.command == "quality":
            dq.report(conn, args.dt)

        elif args.command == "reconcile":
            ok = dq.reconcile(conn)
            print(f"\n对账结果: {'全部一致' if ok else '存在不一致'}")

        elif args.command == "stats":
            _stats(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()

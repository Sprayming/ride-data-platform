"""命令行入口。

用法：
    python -m pipeline.run init                    # 建库建表
    python -m pipeline.run ods                     # 装载 landing 下所有分区
    python -m pipeline.run ods --start 2026-09-01 --end 2026-09-07
    python -m pipeline.run ods --dt 2026-09-01     # 只重跑一天（幂等）
    python -m pipeline.run stats                   # 查看行数与脏数据分布
"""

from __future__ import annotations

import argparse

from . import dq, etl_ods, scheduler
from .db import connect, init_db


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline.run", description="网约车数据中台调度入口")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="建库建表")
    p_ods = sub.add_parser("ods", help="装载 ODS")
    p_ods.add_argument("--dt", help="只装载某一天")
    p_ods.add_argument("--start")
    p_ods.add_argument("--end")
    sub.add_parser("stats", help="查看 ODS 行数与脏数据分布")

    p_dw = sub.add_parser("dw", help="跑分层加工 DWD → DWS → ADS")
    p_dw.add_argument("--dt", help="只跑某一天")
    p_dw.add_argument("--start")
    p_dw.add_argument("--end")
    p_dw.add_argument("--to", default="ads", choices=list(scheduler.JOBS), help="跑到哪一层为止")
    p_dw.add_argument("--verbose", action="store_true", help="打印每条质量规则的明细")

    p_q = sub.add_parser("quality", help="查看质量门禁汇总")
    p_q.add_argument("--dt", help="只看某一天")

    args = parser.parse_args()

    if args.command == "init":
        path = init_db()
        print(f"已初始化: {path}")

    elif args.command == "ods":
        if args.dt:
            conn = etl_ods.connect()
            try:
                with conn:
                    etl_ods.load_dimensions(conn)
                    rows, _ = etl_ods.load_day(conn, args.dt)
                print(f"{args.dt} 装载 {rows:,} 行")
            finally:
                conn.close()
        else:
            etl_ods.load_range(args.start, args.end)

    elif args.command == "stats":
        etl_ods.show_stats()

    elif args.command == "dw":
        if args.dt:
            scheduler.run_dt(args.dt, args.to, args.verbose)
        elif args.start and args.end:
            scheduler.run_range(args.start, args.end, args.to, args.verbose)
        else:
            parser.error("dw 需要 --dt 或 --start/--end")

    elif args.command == "quality":
        conn = connect()
        try:
            dq.report(conn, args.dt)
        finally:
            conn.close()


if __name__ == "__main__":
    main()

"""CLI：python -m agent.run "最近数据质量怎么样" """

from __future__ import annotations

import argparse
import json

from .agent import run_agent


def main() -> None:
    parser = argparse.ArgumentParser(description="数据中台取数/运维 Agent")
    parser.add_argument("message")
    parser.add_argument("--max-steps", type=int, default=4)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    result = run_agent(args.message, args.max_steps)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    print(result["answer"])
    print(
        f"\n[trace] {result['trace_id']} · mode={result['mode']} "
        f"· tools={[step['tool'] for step in result['tool_calls']]}"
    )


if __name__ == "__main__":
    main()

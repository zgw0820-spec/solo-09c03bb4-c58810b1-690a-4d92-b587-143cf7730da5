#!/usr/bin/env python3
"""把对账台账 Account JSON 压成建账/台账状态摘要（demo 脚本用）。"""
import json
import sys


def main() -> None:
    acc = json.load(sys.stdin)
    print("reconciliation_id =", acc["reconciliation_id"])
    print(
        "plan_feasible =", acc["plan_feasible"],
        " reconcilable =", acc["reconcilable"],
    )
    plan = acc.get("plan")
    if plan:
        print(
            f"deadline={plan['deadline_seconds']}s "
            f"estimated_all_bound_at={plan['estimated_all_bound_at_seconds']}s "
            f"total_cost={plan['total_cost']}"
        )
        for p in plan["planned_pods"]:
            print(
                f"  计划 {p['pod']} -> {p['planned_node']} "
                f"({p['planned_zone']}) @{p['planned_bound_at_seconds']}s"
            )
    else:
        print("blockers:", "; ".join(acc.get("blockers", [])))
    for kind, ledger in (("节点日志", acc["node_log"]), ("绑定日志", acc["binding_log"])):
        batches = [b["batch_id"] for b in ledger["batches"]]
        cutoff = ledger["collected_until_seconds"]
        cutoff_text = f"{cutoff}s" if cutoff is not None else "未确认"
        print(
            f"{kind}: 收齐时刻={cutoff_text} "
            f"记录数={ledger['entry_count']} 批次={batches}"
        )


if __name__ == "__main__":
    main()

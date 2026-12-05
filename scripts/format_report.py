#!/usr/bin/env python3
"""把对账报告 JSON 压成可读的逐 Pod 核对表（供 scripts/reconcile_demo.sh 使用）。"""
import json
import sys


def main() -> None:
    r = json.load(sys.stdin)
    print(
        f"对账台账 {r['reconciliation_id']}  核对时点={r['checked_at_seconds']}s "
        f"绑定时限={r['deadline_seconds']}s"
    )
    print(
        f"  绑定日志收齐到时限: {r['binding_log_complete_to_deadline']} | "
        f"节点日志收齐到核对时点: {r['node_log_complete_to_checked_at']}"
    )
    for row in r["rows"]:
        ab = row.get("actual_binding")
        actual = f"{ab['node']}@{ab['bound_at_seconds']}s" if ab else "无绑定记录"
        ready = row.get("actual_node_ready_at_seconds")
        ready_text = f"{ready}s" if ready is not None else "无Ready记录"
        print(
            f"  - {row['pod']}: 计划落点={row['planned_node']}@"
            f"{row['planned_bound_at_seconds']}s | 实际落点={actual} | "
            f"所查节点Ready={ready_text} | 结论={row['result_code']}"
        )
        for detail in row.get("details", []):
            print(f"      · {detail}")
    s = r["summary"]
    print(
        f"  汇总: 一致={s['matched']} 落点漂移={s['placement_drift']} "
        f"异常={s['anomalies']} 待核验={s['pending_verification']} "
        f"全部定论={s['all_conclusive']}"
    )
    if r.get("unplanned_node_records"):
        print(
            "  计划外节点日志: "
            + ", ".join(f"{e['node']}@{e['at_seconds']}s" for e in r["unplanned_node_records"])
        )
    if r.get("unplanned_pod_bindings"):
        print(
            "  计划外Pod绑定: "
            + ", ".join(
                f"{e['pod']}->{e['target_node']}@{e['at_seconds']}s"
                for e in r["unplanned_pod_bindings"]
            )
        )


if __name__ == "__main__":
    main()

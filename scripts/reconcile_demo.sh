#!/usr/bin/env bash
# 对账 API 端到端试跑脚本。
#
# 用法：
#   1) 先启动服务：  docker compose up --build   （或）
#                  python3 -m uvicorn app.main:app --port 8000
#   2) 再运行：     bash scripts/reconcile_demo.sh [BASE_URL]
#      默认 BASE_URL=http://localhost:8000
#
# 脚本演示：建账 -> 两份日志分批补录、收齐时刻推进 -> 中期待核验报告 ->
# 收齐后全部一致 -> 已确认时段新增记录整批退回 -> 原样重传幂等。
set -euo pipefail

BASE="${1:-http://localhost:8000}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${PYTHON:-python3}"
TMPD="$(mktemp -d)"
trap 'rm -rf "$TMPD"' EXIT

section() { printf '\n==================== %s ====================\n' "$1"; }

# 用法：post_json <path> <json-file> [额外 curl 参数...]
post_json() {
  local path="$1" file="$2"; shift 2
  curl -sS -X POST -H 'Content-Type: application/json' \
    --data-binary "@$file" "$@" "$BASE$path"
}

section "0. 健康检查 GET /healthz"
curl -sS "$BASE/healthz"; echo

section "1. 提交原扩容参数 POST /reconciliations（与 /simulate 同参数，按可行方案建账）"
cat > "$TMPD/create.json" <<'JSON'
{
  "deployment_name": "collector",
  "max_skew": 1,
  "pending_replicas": 3,
  "pod_cpu_request": 1.0,
  "budget": 20.0,
  "deadline_seconds": 300,
  "zones": [
    {"name": "zone-a", "bound_replicas": 1},
    {"name": "zone-b", "bound_replicas": 0},
    {"name": "zone-c", "bound_replicas": 0}
  ],
  "nodes": [{"name": "a1", "zone": "zone-a", "available_cpu": 1.0}],
  "node_pools": [
    {"name": "pool-b", "zone": "zone-b", "node_available_cpu": 1.0, "boot_seconds": 60,  "cost_per_node": 5.0},
    {"name": "pool-c", "zone": "zone-c", "node_available_cpu": 1.0, "boot_seconds": 120, "cost_per_node": 5.0}
  ]
}
JSON
CREATE="$(post_json /reconciliations "$TMPD/create.json")"
echo "$CREATE" | "$PY" "$HERE/show_account.py"
RID="$(echo "$CREATE" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["reconciliation_id"])')"
echo ">> RID=$RID"

section "2. 节点日志批次 1/2：两台计划新节点首次 Ready，确认收齐到 120s"
cat > "$TMPD/node1.json" <<'JSON'
{
  "batch_id": "node-batch-1",
  "collected_until_seconds": 120,
  "entries": [
    {"node": "pool-b-node-1", "ready_at_seconds": 60,  "zone": "zone-b"},
    {"node": "pool-c-node-2", "ready_at_seconds": 120, "zone": "zone-c"}
  ]
}
JSON
post_json "/reconciliations/$RID/node-logs" "$TMPD/node1.json" | "$PY" -m json.tool

section "3. 节点日志批次 2/2：补录计划外节点 spare-c@150s，收齐时刻推进到核对时点 300s"
cat > "$TMPD/node2.json" <<'JSON'
{
  "batch_id": "node-batch-2",
  "collected_until_seconds": 300,
  "entries": [
    {"node": "spare-c", "ready_at_seconds": 150, "zone": "zone-c"}
  ]
}
JSON
post_json "/reconciliations/$RID/node-logs" "$TMPD/node2.json" | "$PY" -m json.tool

section "4. 绑定日志批次 1/2：仅 collector-1@60s，绑定台账只收齐到 60s"
cat > "$TMPD/bind1.json" <<'JSON'
{
  "batch_id": "bind-batch-1",
  "collected_until_seconds": 60,
  "entries": [
    {"pod": "collector-1", "node": "pool-b-node-1", "bound_at_seconds": 60, "zone": "zone-b"}
  ]
}
JSON
post_json "/reconciliations/$RID/binding-logs" "$TMPD/bind1.json" | "$PY" -m json.tool

section "5. 中期报告 GET /report?checked_at_seconds=300（collector-2/3 应“待核验”）"
curl -sS "$BASE/reconciliations/$RID/report?checked_at_seconds=300" \
  | "$PY" "$HERE/format_report.py"

section "6. 绑定日志批次 2/2：补录 collector-2/3@120s，绑定台账收齐到时限 300s"
cat > "$TMPD/bind2.json" <<'JSON'
{
  "batch_id": "bind-batch-2",
  "collected_until_seconds": 300,
  "entries": [
    {"pod": "collector-2", "node": "pool-c-node-2", "bound_at_seconds": 120, "zone": "zone-c"},
    {"pod": "collector-3", "node": "a1",           "bound_at_seconds": 120, "zone": "zone-a"}
  ]
}
JSON
post_json "/reconciliations/$RID/binding-logs" "$TMPD/bind2.json" | "$PY" -m json.tool

section "7. 最终报告（三份 Pod 全部 MATCH，计划外节点 spare-c 单列）"
curl -sS "$BASE/reconciliations/$RID/report?checked_at_seconds=300" \
  | "$PY" "$HERE/format_report.py"

section "8. 反例：向已确认到 300s 的节点台账塞入已确认时段内的新增节点 -> 409 整批退回"
cat > "$TMPD/bad-node.json" <<'JSON'
{
  "collected_until_seconds": 300,
  "entries": [
    {"node": "pool-b-node-1", "ready_at_seconds": 60, "zone": "zone-b"},
    {"node": "ghost-node", "ready_at_seconds": 50}
  ]
}
JSON
post_json "/reconciliations/$RID/node-logs" "$TMPD/bad-node.json" -w '\nHTTP_STATUS=%{http_code}\n'

section "9. 退回后台账照旧；用原 batch_id 原样重传 node-batch-1 -> replay=true"
curl -sS "$BASE/reconciliations/$RID" | "$PY" "$HERE/show_account.py"
post_json "/reconciliations/$RID/node-logs" "$TMPD/node1.json" \
  | "$PY" -c 'import sys,json; d=json.load(sys.stdin); print("原样重传: accepted=%s replay=%s 批次=%s" % (d["accepted"], d["replay"], [b["batch_id"] for b in d["ledger"]["batches"]]))'

section "全部演示步骤完成。交互式文档见 $BASE/docs"

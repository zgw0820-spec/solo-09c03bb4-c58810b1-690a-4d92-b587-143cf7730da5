# 跨区监控采集器 Pending Pod 扩容演练

值班员面对的问题：跨区监控采集器（单个 Deployment）的 Pod 一直 Pending，需要知道
**该在哪个节点池扩容、多久能绑齐、花多少钱**。本服务在本地模拟这一过程：

- 单个 Deployment，最多 **3 个可用区**、**6 个待绑副本**
- 拓扑分布约束按 `DoNotSchedule` + `maxSkew` 处理
- 在**总预算**和**绑定时限**内模拟节点池扩容
- 复查缺口时把**仍在开机的节点**算进未来容量，不为同一缺口重复开机
- 推进演练时间后，只在 **Ready** 节点上绑定 Pod
- 返回各区新增节点、绑定明细、预计绑齐时间和费用；**无解则说明阻碍，不新增节点**
- 扩容后提供**对账 API**（`/reconciliations`）：提交同一套扩容参数按可行方案建账，
  分批录入「节点首次 Ready」与「Pod 首次绑定（含实际节点）」两份日志，
  逐 Pod 核对计划落点 / 实际落点 / 绑定时限，收齐不足或证据冲突时标「待核验」

## 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，文档见 http://localhost:8000/docs
```

本地无 Docker 时也可：`pip install -r requirements.txt && uvicorn app.main:app --port 8000`

## 可试跑的 API 请求

### 1. 需要跨区扩容的有解场景

zone-a 有 1 个已绑副本和 1 台剩 1 CPU 的节点，3 个 Pod 待绑（各要 1 CPU），
`maxSkew=1` 迫使扩容分散到 zone-b / zone-c：

```bash
curl -s http://localhost:8000/simulate -H 'Content-Type: application/json' -d '{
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
  "nodes": [
    {"name": "a1", "zone": "zone-a", "available_cpu": 1.0}
  ],
  "node_pools": [
    {"name": "pool-b", "zone": "zone-b", "node_available_cpu": 1.0, "boot_seconds": 60,  "cost_per_node": 5.0},
    {"name": "pool-c", "zone": "zone-c", "node_available_cpu": 1.0, "boot_seconds": 120, "cost_per_node": 5.0}
  ]
}' | python3 -m json.tool
```

关键返回：`feasible=true`，`new_nodes_per_zone={"zone-b":1,"zone-c":1}`，
`estimated_all_bound_at_seconds=120`（等 zone-c 节点 Ready），`total_cost=10`。

### 2. 复查不为同一缺口重复开机

一台 2 CPU 的新节点足以绑 2 个待绑副本，只开 1 台：

```bash
curl -s http://localhost:8000/simulate -H 'Content-Type: application/json' -d '{
  "max_skew": 1,
  "pending_replicas": 2,
  "pod_cpu_request": 1.0,
  "budget": 100.0,
  "deadline_seconds": 1000,
  "zones": [{"name": "zone-a", "bound_replicas": 0}],
  "node_pools": [
    {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 2.0, "boot_seconds": 100, "cost_per_node": 10.0}
  ]
}' | python3 -m json.tool
```

关键返回：`new_nodes_per_zone={"zone-a": 1}`，`total_cost=10`。

### 3. 无解场景（说明阻碍，不新增节点）

`maxSkew=1` 下第二个副本只能去 zone-b，但 zone-b 没有节点池：

```bash
curl -s http://localhost:8000/simulate -H 'Content-Type: application/json' -d '{
  "max_skew": 1,
  "pending_replicas": 2,
  "pod_cpu_request": 1.0,
  "budget": 100.0,
  "deadline_seconds": 1000,
  "zones": [
    {"name": "zone-a", "bound_replicas": 0},
    {"name": "zone-b", "bound_replicas": 0}
  ],
  "node_pools": [
    {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 1.0, "boot_seconds": 10, "cost_per_node": 1.0}
  ]
}' | python3 -m json.tool
```

关键返回：`feasible=false`，`blockers` 说明"skew 允许扩容的区 ['zone-b'] 没有对应节点池"，
`scale_actions=[]`、`total_cost=0`（不新增节点）。预算不足、开机超时同类，阻碍原因会相应变化。

## 扩容后对账 API（`/reconciliations`）

扩容完成后，值班员要核对采集 Pod 的**实际落点**与**绑定时限**。对账 API 与 `/simulate`
共用同一套请求模型和同一个模拟引擎：提交**原扩容参数**即按 `/simulate` 的**可行方案**
和 `deadline_seconds` 建账，计划 Pod / 计划节点全部来自该方案。

### 对账规则（与需求逐条对应）

- 两份日志**分开录入、可分批补录**，时间都从演练开始算（秒）：
  - 节点日志 `node-logs`：每条是一个节点的**首次 Ready**（`node` + `ready_at_seconds`），
    **可以包含计划外节点**；请求 `nodes[]` 里的原有节点一律视为 **0s Ready**（系统事实，
    不接受日志改写）。
  - 绑定日志 `binding-logs`：每条是一个 Pod 的**首次绑定**（`pod` + 实际 `node` +
    `bound_at_seconds`）。
- 每份日志各有一个**收齐时刻** `collected_until_seconds`（"本批已确认收齐到该演练时刻"），
  多批提交后取高水位，**只能向前推进**。
- **已确认时段**（事件时刻 ≤ 当前收齐时刻）只接受**原样重传**：批次里出现台账没有的键
  （新增）或同键字段不一致（改动），**整批退回** `409 BATCH_CONTENT_CONFLICT`，
  台账记录、收齐时刻、对账结论一律不变；整批校验先于提交，不会部分落账。
  带相同 `batch_id` 且内容完全相同的重发按幂等重放处理（`replay=true`，不新增批次）。
- 报告 `GET /reconciliations/{id}/report?checked_at_seconds=...` 按 Pod 列出
  **计划落点、实际落点、对账结果**：
  - **按时绑定**（实际绑定时刻 ≤ 时限）：查**实际节点**在绑定时刻是否已有 Ready 记录。
    实际节点是原有节点时按 0s Ready 直接成立；是新节点时，节点日志必须已收齐到
    **核对时点** `checked_at_seconds`（缺省取时限），否则该 Pod 标 `PENDING_VERIFICATION`。
  - **时限内未绑**（无 ≤ 时限的绑定记录，或只有超时后的迟绑记录）：绑定日志必须已收齐到
    **时限**，否则标待核验；收齐后查**计划节点**到时限是否已 Ready（原有节点按 0s），
    节点日志同样要收齐到核对时点。
- 结论码：

  | `result_code` | 含义 |
  | --- | --- |
  | `MATCH_ON_TIME` | 一致：按时绑定、实际节点=计划节点、绑定时节点已 Ready |
  | `DRIFT_ON_TIME` | 落点漂移：按时绑到其他节点（含计划外节点），该节点绑定时已 Ready |
  | `ACTUAL_NODE_NOT_READY_AT_BINDING` | 异常：按时绑定，但实际节点绑定时无 Ready 记录（或 Ready 晚于绑定） |
  | `PLANNED_NODE_READY_BUT_POD_UNBOUND` | 异常：时限内未绑，计划节点到时限已 Ready |
  | `PLANNED_NODE_NOT_READY_BY_DEADLINE` | 异常：时限内未绑，计划节点到时限未 Ready |
  | `PENDING_VERIFICATION` | 待核验：绑定/节点日志收齐范围不足，无法定论 |

  报告还单列 `unplanned_node_records`（计划外节点日志）与 `unplanned_pod_bindings`
  （计划外 Pod 绑定），`summary` 给出一致/漂移/异常/待核验计数。

> 台账保存在服务进程内存中（与 `/simulate` 一样无持久化），容器重启后需重新建账补录；
> 单容器单 uvicorn 进程下分批请求共享同一台账。

### 可直接试跑的请求（对应上面场景 1 的参数）

先启动服务（`docker compose up --build` 或本地 `uvicorn app.main:app --port 8000`），
然后：

```bash
BASE=http://localhost:8000

# 1) 提交原扩容参数建账；记下返回的 reconciliation_id（下面用 $RID）
RID=$(curl -s "$BASE/reconciliations" -H 'Content-Type: application/json' \
  -d '{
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
  }' | python3 -c 'import sys,json;print(json.load(sys.stdin)["reconciliation_id"])')
echo "$RID"
```

建账后的计划（节点名中的序号是全局扩容序号，以返回为准）：
`collector-1 → pool-b-node-1 @60s`、`collector-2 → pool-c-node-2 @120s`、
`collector-3 → a1（原有节点，0s Ready）@120s`。

```bash
# 2) 节点日志批次 1：两台计划新节点 Ready，确认收齐到 120s
curl -s "$BASE/reconciliations/$RID/node-logs" -H 'Content-Type: application/json' -d '{
  "batch_id": "node-batch-1",
  "collected_until_seconds": 120,
  "entries": [
    {"node": "pool-b-node-1", "ready_at_seconds": 60,  "zone": "zone-b"},
    {"node": "pool-c-node-2", "ready_at_seconds": 120, "zone": "zone-c"}
  ]
}' | python3 -m json.tool

# 3) 节点日志批次 2：补录一台计划外节点 spare-c@150s，收齐时刻推进到核对时点 300s
curl -s "$BASE/reconciliations/$RID/node-logs" -H 'Content-Type: application/json' -d '{
  "batch_id": "node-batch-2",
  "collected_until_seconds": 300,
  "entries": [
    {"node": "spare-c", "ready_at_seconds": 150, "zone": "zone-c"}
  ]
}' | python3 -m json.tool

# 4) 绑定日志批次 1：只录 collector-1@60s，绑定台账仅收齐到 60s
curl -s "$BASE/reconciliations/$RID/binding-logs" -H 'Content-Type: application/json' -d '{
  "batch_id": "bind-batch-1",
  "collected_until_seconds": 60,
  "entries": [
    {"pod": "collector-1", "node": "pool-b-node-1", "bound_at_seconds": 60, "zone": "zone-b"}
  ]
}' | python3 -m json.tool

# 5) 中期报告（核对时点 300s）：collector-1 已可判 MATCH；
#    collector-2/3 因绑定日志未收齐到时限 300s 标 PENDING_VERIFICATION
curl -s "$BASE/reconciliations/$RID/report?checked_at_seconds=300" \
  | python3 -m json.tool

# 6) 绑定日志批次 2：补录 collector-2/3@120s，绑定台账收齐到时限 300s
curl -s "$BASE/reconciliations/$RID/binding-logs" -H 'Content-Type: application/json' -d '{
  "batch_id": "bind-batch-2",
  "collected_until_seconds": 300,
  "entries": [
    {"pod": "collector-2", "node": "pool-c-node-2", "bound_at_seconds": 120, "zone": "zone-c"},
    {"pod": "collector-3", "node": "a1",           "bound_at_seconds": 120, "zone": "zone-a"}
  ]
}' | python3 -m json.tool

# 7) 最终报告：三个 Pod 全部 MATCH_ON_TIME，计划外节点 spare-c 出现在 unplanned_node_records
curl -s "$BASE/reconciliations/$RID/report?checked_at_seconds=300" \
  | python3 -m json.tool
```

**整批退回与原样重传**（接着上面的 `$RID`）：

```bash
# 8) 节点台账已确认到 300s；本批在已确认时段 [0,300] 内新增 ghost-node@50s
#    -> HTTP 409，detail.code=BATCH_CONTENT_CONFLICT，conflicts[0].type=NEW_RECORD_IN_CONFIRMED_WINDOW
curl -s -w '\nHTTP_STATUS=%{http_code}\n' \
  "$BASE/reconciliations/$RID/node-logs" -H 'Content-Type: application/json' -d '{
  "collected_until_seconds": 300,
  "entries": [
    {"node": "pool-b-node-1", "ready_at_seconds": 60, "zone": "zone-b"},
    {"node": "ghost-node", "ready_at_seconds": 50}
  ]
}'

# 9) 台账照旧（仍是 3 条节点记录、收齐到 300s、2 个批次）
curl -s "$BASE/reconciliations/$RID" | python3 -m json.tool

# 10) 用原 batch_id + 原内容重传 node-batch-1 -> 200 且 replay=true，不新增批次
curl -s "$BASE/reconciliations/$RID/node-logs" -H 'Content-Type: application/json' -d '{
  "batch_id": "node-batch-1",
  "collected_until_seconds": 120,
  "entries": [
    {"node": "pool-b-node-1", "ready_at_seconds": 60,  "zone": "zone-b"},
    {"node": "pool-c-node-2", "ready_at_seconds": 120, "zone": "zone-c"}
  ]
}' | python3 -m json.tool
```

**漂移场景试跑**：把步骤 2/3 的节点日志换成含计划外节点 `spare-bx@30s`，并把
`collector-1` 的实际绑定改成 `spare-bx@30s`（其余不变），报告中 `collector-1` 即为
`DRIFT_ON_TIME`（`placement_match=false`，实际节点 30s Ready 早于绑定 30s）。
把 `collector-1` 改绑到 `rogue-node@100s` 而节点日志记 `rogue-node@200s Ready`，
则结论为 `ACTUAL_NODE_NOT_READY_AT_BINDING`。

仓库还提供一键脚本（自动完成上面 1–10 的主流程并打印逐 Pod 核对表）：

```bash
bash scripts/reconcile_demo.sh http://localhost:8000
# 输出可读的逐 Pod 结论；格式化器在 scripts/format_report.py
```

对账相关端点一览：

| 方法与路径 | 作用 |
| --- | --- |
| `POST /reconciliations` | 提交原扩容参数（`SimulateRequest`）建账，201 返回台账与计划 |
| `GET /reconciliations` | 列出全部台账及两份日志收齐时刻/记录数 |
| `GET /reconciliations/{id}` | 台账详情：参数快照、计划落点/计划节点、两份日志记录与批次 |
| `POST /reconciliations/{id}/node-logs` | 分批录入节点首次 Ready 日志 |
| `POST /reconciliations/{id}/binding-logs` | 分批录入 Pod 首次绑定日志 |
| `GET /reconciliations/{id}/report?checked_at_seconds=` | 逐 Pod 对账报告（`checked_at_seconds` 缺省为时限） |

交互文档：服务启动后访问 http://localhost:8000/docs （Swagger）可直接试调。

## 输入字段

| 字段 | 含义 |
| --- | --- |
| `max_skew` | 拓扑分布约束 maxSkew（DoNotSchedule） |
| `pending_replicas` | 待绑副本数，≤6 |
| `pod_cpu_request` | 单 Pod CPU 请求 |
| `budget` / `deadline_seconds` | 总预算 / 绑定时限（秒） |
| `zones[].bound_replicas` | 各区已绑副本数 |
| `nodes[]` | 现有 Ready 节点：区、可用 CPU |
| `node_pools[]` | 节点池：所在区、单台新节点可用 CPU、开机用时、单台费用 |

## 测试

```bash
pip install -r requirements.txt pytest httpx
python3 -m pytest tests/ -q
```

- `tests/test_simulate.py`：原 `/simulate` 关键流程（绑定、跨区扩容、复查防重复开机、
  skew/预算/时限无解、入参校验），共 8 个。
- `tests/test_reconcile.py`：对账 API 19 个用例，覆盖建账复用可行方案、分批补录与收齐
  时刻推进、两类待核验闸门、已确认时段新增/改动整批退回与原子性、收齐时刻不可回退、
  batch_id 幂等重放、落点漂移、实际节点未 Ready、时限内未绑的计划节点核查、迟绑、
  计划外节点/Pod、无解方案拒绝建账录入、404/422。

## 交付与自测说明

已实现清单、本机实测结果（27 个测试通过、真实 uvicorn 端到端走查与 README curl
序列断言）以及未完成/限制（本环境无 Docker 运行时、未实际构建镜像、台账为内存存储等）
见 [DELIVERY.md](DELIVERY.md)。

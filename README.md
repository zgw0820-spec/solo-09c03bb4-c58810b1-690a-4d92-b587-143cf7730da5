# 跨区监控采集器 Pending Pod 扩容演练

值班员面对的问题：跨区监控采集器（单个 Deployment）的 Pod 一直 Pending，需要知道
**该在哪个节点池扩容、多久能绑齐、花多少钱**。本服务在本地模拟这一过程：

- 单个 Deployment，最多 **3 个可用区**、**6 个待绑副本**
- 拓扑分布约束按 `DoNotSchedule` + `maxSkew` 处理
- 在**总预算**和**绑定时限**内模拟节点池扩容
- 复查缺口时把**仍在开机的节点**算进未来容量，不为同一缺口重复开机
- 推进演练时间后，只在 **Ready** 节点上绑定 Pod
- 返回各区新增节点、绑定明细、预计绑齐时间和费用；**无解则说明阻碍，不新增节点**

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

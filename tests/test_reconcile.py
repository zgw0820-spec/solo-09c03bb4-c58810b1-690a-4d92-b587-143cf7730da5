"""对账 API 关键场景测试。

覆盖：建账复用 /simulate 可行方案；两份日志分批补录与收齐时刻推进；
待核验闸门（绑定日志到时限、节点日志到核对时点）；已确认时段原样重传/
新增改动整批退回且原子性；落点一致/漂移/实际节点未 Ready；时限内未绑的
计划节点核查；计划外节点/Pod；无解方案拒绝对账；404/422。
"""
from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)

# README 场景 1：跨区扩容，计划为
#   collector-1 -> pool-b-node-1 (zone-b) @60
#   collector-2 -> pool-c-node-2 (zone-c) @120   （boot_seq 全局递增，故为 node-2）
#   collector-3 -> a1            (zone-a, 原有节点) @120
SCENARIO_PAYLOAD = {
    "deployment_name": "collector",
    "max_skew": 1,
    "pending_replicas": 3,
    "pod_cpu_request": 1.0,
    "budget": 20.0,
    "deadline_seconds": 300,
    "zones": [
        {"name": "zone-a", "bound_replicas": 1},
        {"name": "zone-b", "bound_replicas": 0},
        {"name": "zone-c", "bound_replicas": 0},
    ],
    "nodes": [{"name": "a1", "zone": "zone-a", "available_cpu": 1.0}],
    "node_pools": [
        {"name": "pool-b", "zone": "zone-b", "node_available_cpu": 1.0,
         "boot_seconds": 60, "cost_per_node": 5.0},
        {"name": "pool-c", "zone": "zone-c", "node_available_cpu": 1.0,
         "boot_seconds": 120, "cost_per_node": 5.0},
    ],
}

NODE_LOG_FULL = [
    {"node": "pool-b-node-1", "ready_at_seconds": 60, "zone": "zone-b"},
    {"node": "pool-c-node-2", "ready_at_seconds": 120, "zone": "zone-c"},
]

BINDING_LOG_FULL = [
    {"pod": "collector-1", "node": "pool-b-node-1", "bound_at_seconds": 60, "zone": "zone-b"},
    {"pod": "collector-2", "node": "pool-c-node-2", "bound_at_seconds": 120, "zone": "zone-c"},
    {"pod": "collector-3", "node": "a1", "bound_at_seconds": 120, "zone": "zone-a"},
]


def create_account(payload=None):
    resp = client.post("/reconciliations", json=payload or SCENARIO_PAYLOAD)
    assert resp.status_code == 201, resp.text
    return resp.json()["reconciliation_id"]


def upload_nodes(rid, entries, until, batch_id=None):
    body = {"collected_until_seconds": until, "entries": entries}
    if batch_id is not None:
        body["batch_id"] = batch_id
    return client.post(f"/reconciliations/{rid}/node-logs", json=body)


def upload_bindings(rid, entries, until, batch_id=None):
    body = {"collected_until_seconds": until, "entries": entries}
    if batch_id is not None:
        body["batch_id"] = batch_id
    return client.post(f"/reconciliations/{rid}/binding-logs", json=body)


def report(rid, checked_at=None):
    url = f"/reconciliations/{rid}/report"
    if checked_at is not None:
        url += f"?checked_at_seconds={checked_at}"
    return client.get(url)


def rows_by_pod(rep):
    return {r["pod"]: r for r in rep["rows"]}


# ---- 建账 -------------------------------------------------------------------

def test_create_account_builds_ledger_from_feasible_simulate_plan():
    resp = client.post("/reconciliations", json=SCENARIO_PAYLOAD)
    assert resp.status_code == 201
    acc = resp.json()
    assert acc["plan_feasible"] is True and acc["reconcilable"] is True
    assert acc["request"]["deadline_seconds"] == 300
    plan = acc["plan"]
    assert plan["deadline_seconds"] == 300
    assert plan["estimated_all_bound_at_seconds"] == 120
    assert plan["total_cost"] == 10.0
    assert plan["new_nodes_per_zone"] == {"zone-b": 1, "zone-c": 1}
    assert [(p["pod"], p["planned_node"], p["planned_bound_at_seconds"])
            for p in plan["planned_pods"]] == [
        ("collector-1", "pool-b-node-1", 60),
        ("collector-2", "pool-c-node-2", 120),
        ("collector-3", "a1", 120),
    ]
    nodes = {n["node"]: n for n in plan["planned_nodes"]}
    assert nodes["a1"]["ready_at_seconds"] == 0
    assert nodes["a1"]["source"] == "existing_node"
    assert nodes["pool-b-node-1"]["ready_at_seconds"] == 60
    assert nodes["pool-c-node-2"]["ready_at_seconds"] == 120
    # 初始两份台账为空、收齐时刻未知
    assert acc["node_log"]["collected_until_seconds"] is None
    assert acc["binding_log"]["collected_until_seconds"] is None
    assert acc["node_log"]["entries"] == [] and acc["binding_log"]["entries"] == []


def test_account_list_and_detail_and_404():
    rid = create_account()
    lst = client.get("/reconciliations").json()
    assert any(a["reconciliation_id"] == rid for a in lst)
    detail = client.get(f"/reconciliations/{rid}")
    assert detail.status_code == 200
    assert detail.json()["reconciliation_id"] == rid
    assert client.get("/reconciliations/rec-does-not-exist").status_code == 404
    r = report("rec-does-not-exist")
    assert r.status_code == 404
    assert r.json()["detail"]["code"] == "RECONCILIATION_NOT_FOUND"


def test_reconciliation_accepts_same_validation_as_simulate():
    # 与 /simulate 同一请求模型：pending=7 触发 422
    bad = dict(SCENARIO_PAYLOAD, pending_replicas=7)
    assert client.post("/reconciliations", json=bad).status_code == 422
    # 原 /simulate 行为保持不变
    assert client.post("/simulate", json=SCENARIO_PAYLOAD).json()["feasible"] is True


# ---- 正常全一致 + 分批推进 ----------------------------------------------------

def test_full_match_with_incremental_batches_and_markers_advancing():
    rid = create_account()

    # 节点日志分两批：第一批确认到 120s（两台计划新节点都已 Ready）
    r = upload_nodes(rid, NODE_LOG_FULL, until=120, batch_id="node-1")
    assert r.status_code == 200, r.text
    assert r.json()["replay"] is False
    assert r.json()["ledger"]["collected_until_seconds"] == 120
    assert r.json()["ledger"]["entry_count"] == 2

    # 第二批补录一台计划外节点（150s Ready，晚于旧高水位 120，属未确认时段），
    # 同时把节点收齐时刻推进到核对时点 300
    r = upload_nodes(rid, [{"node": "spare-c", "ready_at_seconds": 150, "zone": "zone-c"}],
                     until=300, batch_id="node-2")
    assert r.status_code == 200, r.text
    ledger = r.json()["ledger"]
    assert ledger["collected_until_seconds"] == 300
    assert ledger["entry_count"] == 3
    assert [b["batch_id"] for b in ledger["batches"]] == ["node-1", "node-2"]

    # 绑定日志第一批只确认到 60s：只有 collector-1 的绑定
    r = upload_bindings(rid, [BINDING_LOG_FULL[0]], until=60, batch_id="bind-1")
    assert r.status_code == 200, r.text
    assert r.json()["ledger"]["collected_until_seconds"] == 60

    # 第二批补录 120s 的两条绑定，收齐到时限 300
    r = upload_bindings(rid, BINDING_LOG_FULL[1:], until=300, batch_id="bind-2")
    assert r.status_code == 200, r.text
    assert r.json()["ledger"]["collected_until_seconds"] == 300
    assert r.json()["ledger"]["entry_count"] == 3

    rep = report(rid, checked_at=300).json()
    assert rep["binding_log_complete_to_deadline"] is True
    assert rep["node_log_complete_to_checked_at"] is True
    rows = rows_by_pod(rep)
    assert set(rows) == {"collector-1", "collector-2", "collector-3"}

    c1 = rows["collector-1"]
    assert c1["result_code"] == "MATCH_ON_TIME"
    assert c1["binding_timing"] == "on_time"
    assert c1["placement_match"] is True
    assert c1["actual_binding"] == {
        "node": "pool-b-node-1", "bound_at_seconds": 60, "zone": "zone-b"}
    assert c1["actual_node_ready_at_seconds"] == 60
    assert c1["node_readiness"] == "ready_before_binding"

    c2 = rows["collector-2"]
    assert c2["result_code"] == "MATCH_ON_TIME"
    assert c2["actual_node_ready_at_seconds"] == 120  # Ready 与绑定同一刻也算已 Ready

    c3 = rows["collector-3"]
    assert c3["result_code"] == "MATCH_ON_TIME"
    assert c3["planned_node"] == "a1"
    assert c3["actual_node_ready_at_seconds"] == 0
    assert c3["node_readiness"] == "existing_node_zero"

    assert rep["summary"]["matched"] == 3
    assert rep["summary"]["pending_verification"] == 0
    assert rep["summary"]["anomalies"] == 0
    assert rep["summary"]["all_conclusive"] is True
    # 计划外节点被单列
    assert [u["node"] for u in rep["unplanned_node_records"]] == ["spare-c"]

    # 省略 checked_at 时默认取 deadline=300，结论一致
    rep_default = report(rid).json()
    assert rep_default["checked_at_seconds"] == 300
    assert rep_default["summary"]["matched"] == 3


# ---- 待核验闸门 ----------------------------------------------------------------

def test_pending_verification_when_logs_not_collected_far_enough():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=120)  # 节点只收齐到 120
    upload_bindings(rid, [BINDING_LOG_FULL[0]], until=60)  # 绑定只收齐到 60

    rep = report(rid, checked_at=300).json()
    assert rep["node_log_complete_to_checked_at"] is False
    assert rep["binding_log_complete_to_deadline"] is False
    rows = rows_by_pod(rep)

    # collector-1 虽有按时绑定记录，但实际节点是新节点，节点日志未到核对时点 -> 待核验
    assert rows["collector-1"]["result_code"] == "PENDING_VERIFICATION"
    assert rows["collector-1"]["node_readiness"] == "node_log_incomplete"
    assert any("核对时点 300" in d for d in rows["collector-1"]["details"])

    # collector-2/3 无 <= 时限绑定记录，绑定日志未收齐到时限 -> 待核验
    assert rows["collector-2"]["result_code"] == "PENDING_VERIFICATION"
    assert rows["collector-3"]["result_code"] == "PENDING_VERIFICATION"
    assert all(any("未收齐到时限 300" in d for d in r["details"])
               for r in (rows["collector-2"], rows["collector-3"]))
    assert rep["summary"]["pending_verification"] == 3
    assert rep["summary"]["all_conclusive"] is False

    # 两份日志分别推进收齐时刻后，结论转为全部一致
    r = upload_nodes(rid, NODE_LOG_FULL, until=300)  # 原样重传已确认记录 + 推进高水位
    assert r.status_code == 200
    r = upload_bindings(rid, BINDING_LOG_FULL[1:], until=300)
    assert r.status_code == 200
    rep2 = report(rid, checked_at=300).json()
    assert rep2["summary"]["matched"] == 3
    assert rep2["summary"]["pending_verification"] == 0


def test_checked_at_gate_applies_to_new_nodes_but_not_original_nodes():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=200)  # 节点收齐到 200
    upload_bindings(rid, BINDING_LOG_FULL, until=300)

    # 核对时点 300：两台新节点的核查受闸门阻挡；a1 是原有节点按 0s 规则直接成立
    rep = report(rid, checked_at=300).json()
    rows = rows_by_pod(rep)
    assert rows["collector-1"]["result_code"] == "PENDING_VERIFICATION"
    assert rows["collector-2"]["result_code"] == "PENDING_VERIFICATION"
    assert rows["collector-3"]["result_code"] == "MATCH_ON_TIME"
    assert rows["collector-3"]["node_readiness"] == "existing_node_zero"

    # 核对时点降到已收齐范围内（200）：全部可定论
    rep2 = report(rid, checked_at=200).json()
    assert rep2["node_log_complete_to_checked_at"] is True
    assert rep2["summary"]["matched"] == 3


# ---- 已确认时段的重传保护 -------------------------------------------------------

def test_new_record_in_confirmed_window_rejects_whole_batch_and_keeps_state():
    rid = create_account()
    r = upload_nodes(rid, NODE_LOG_FULL, until=300, batch_id="node-full")
    assert r.status_code == 200

    bad = upload_nodes(rid, [
        NODE_LOG_FULL[0],  # 原样重传的已确认记录
        {"node": "ghost-node", "ready_at_seconds": 50},  # 已确认时段内的“新增”
    ], until=300)
    assert bad.status_code == 409
    body = bad.json()["detail"]
    assert body["code"] == "BATCH_CONTENT_CONFLICT"
    assert body["conflicts"][0]["type"] == "NEW_RECORD_IN_CONFIRMED_WINDOW"
    assert body["conflicts"][0]["key"] == "ghost-node"

    # 台账、收齐时刻、批次数全部照旧
    acc = client.get(f"/reconciliations/{rid}").json()
    ledger = acc["node_log"]
    assert ledger["collected_until_seconds"] == 300
    assert ledger["entry_count"] == 2
    assert {e["node"] for e in ledger["entries"]} == {
        "pool-b-node-1", "pool-c-node-2"}
    assert len(ledger["batches"]) == 1


def test_changed_record_in_confirmed_window_rejects_whole_batch():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)

    bad = upload_nodes(rid, [
        {"node": "pool-b-node-1", "ready_at_seconds": 59, "zone": "zone-b"},  # 60 -> 59
    ], until=300)
    assert bad.status_code == 409
    conflict = bad.json()["detail"]["conflicts"][0]
    assert conflict["type"] == "CHANGED_RECORD_IN_CONFIRMED_WINDOW"
    assert conflict["existing"]["ready_at_seconds"] == 60
    assert conflict["incoming"]["ready_at_seconds"] == 59

    acc = client.get(f"/reconciliations/{rid}").json()
    rec = next(e for e in acc["node_log"]["entries"] if e["node"] == "pool-b-node-1")
    assert rec["at_seconds"] == 60  # 改动未生效


def test_mixed_batch_rejection_is_atomic_for_unconfirmed_entries():
    rid = create_account()
    # 第一批确认到 100s
    upload_nodes(rid, [NODE_LOG_FULL[0]], until=100)  # pool-b-node-1 @60

    # 坏批：含一条已确认记录的原样重传 + 一条已确认窗口新增(ghost@50)
    # + 一条未确认时段的新记录(future@150，本可受理)
    bad = upload_nodes(rid, [
        NODE_LOG_FULL[0],
        {"node": "ghost@50", "ready_at_seconds": 50},
        {"node": "future-node", "ready_at_seconds": 150},
    ], until=200)
    assert bad.status_code == 409
    acc = client.get(f"/reconciliations/{rid}").json()
    nodes = {e["node"] for e in acc["node_log"]["entries"]}
    assert "ghost@50" not in nodes
    assert "future-node" not in nodes  # 整批退回，未确认部分也不得落账
    assert nodes == {"pool-b-node-1"}
    assert acc["node_log"]["collected_until_seconds"] == 100
    assert len(acc["node_log"]["batches"]) == 1


def test_collected_until_cannot_move_backward():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)
    bad = upload_nodes(rid, [], until=100)  # 空批次仅试图回退收齐时刻
    assert bad.status_code == 409
    assert bad.json()["detail"]["code"] == "COLLECTED_UNTIL_REGRESSED"
    acc = client.get(f"/reconciliations/{rid}").json()
    assert acc["node_log"]["collected_until_seconds"] == 300


def test_batch_id_replay_is_idempotent_and_id_reuse_with_other_payload_conflicts():
    rid = create_account()
    body_entries = NODE_LOG_FULL
    r1 = upload_nodes(rid, body_entries, until=300, batch_id="same-id")
    assert r1.status_code == 200 and r1.json()["replay"] is False
    # 同 batch_id + 同内容：原样重放，不新增批次
    r2 = upload_nodes(rid, body_entries, until=300, batch_id="same-id")
    assert r2.status_code == 200 and r2.json()["replay"] is True
    ledger = r2.json()["ledger"]
    assert len(ledger["batches"]) == 1 and ledger["entry_count"] == 2
    # 同 batch_id 不同内容：冲突退回
    r3 = upload_nodes(rid, [NODE_LOG_FULL[0]], until=300, batch_id="same-id")
    assert r3.status_code == 409
    assert r3.json()["detail"]["code"] == "BATCH_ID_CONFLICT"
    acc = client.get(f"/reconciliations/{rid}").json()
    assert len(acc["node_log"]["batches"]) == 1
    assert acc["node_log"]["entry_count"] == 2


# ---- 落点漂移 / 节点 Ready 核查 -------------------------------------------------

def test_on_time_binding_to_unplanned_ready_node_is_drift():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL + [
        {"node": "spare-bx", "ready_at_seconds": 30, "zone": "zone-b"},
    ], until=300)
    upload_bindings(rid, [
        {"pod": "collector-1", "node": "spare-bx", "bound_at_seconds": 30, "zone": "zone-b"},
        BINDING_LOG_FULL[1],
        BINDING_LOG_FULL[2],
    ], until=300)

    rep = report(rid).json()  # 默认 checked_at=deadline=300
    rows = rows_by_pod(rep)
    c1 = rows["collector-1"]
    assert c1["result_code"] == "DRIFT_ON_TIME"
    assert c1["placement_match"] is False
    assert c1["planned_node"] == "pool-b-node-1"
    assert c1["actual_binding"]["node"] == "spare-bx"
    assert c1["actual_node_ready_at_seconds"] == 30
    assert c1["node_readiness"] == "ready_before_binding"
    assert any("计划外节点" in d for d in c1["details"])
    assert rep["summary"]["placement_drift"] == 1
    assert rep["summary"]["matched"] == 2
    assert rep["summary"]["anomalies"] == 0
    assert [u["node"] for u in rep["unplanned_node_records"]] == ["spare-bx"]


def test_on_time_binding_but_actual_node_ready_after_binding_is_anomaly():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL + [
        {"node": "rogue-node", "ready_at_seconds": 200, "zone": "zone-b"},
    ], until=300)
    upload_bindings(rid, [
        {"pod": "collector-1", "node": "rogue-node", "bound_at_seconds": 100, "zone": "zone-b"},
        BINDING_LOG_FULL[1],
        BINDING_LOG_FULL[2],
    ], until=300)

    row = rows_by_pod(report(rid).json())["collector-1"]
    assert row["result_code"] == "ACTUAL_NODE_NOT_READY_AT_BINDING"
    assert row["node_readiness"] == "ready_after_binding"
    assert row["actual_node_ready_at_seconds"] == 200
    rep = report(rid).json()
    assert rep["summary"]["anomalies"] == 1
    assert rep["summary"]["all_conclusive"] is True  # 结论明确，不是待核验


def test_on_time_binding_to_node_without_any_ready_record_is_anomaly():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)  # 完整收齐但没有 ghost-node
    upload_bindings(rid, [
        {"pod": "collector-1", "node": "ghost-node", "bound_at_seconds": 60},
        BINDING_LOG_FULL[1],
        BINDING_LOG_FULL[2],
    ], until=300)
    row = rows_by_pod(report(rid).json())["collector-1"]
    assert row["result_code"] == "ACTUAL_NODE_NOT_READY_AT_BINDING"
    assert row["node_readiness"] == "no_ready_record"


# ---- 时限内未绑分支 --------------------------------------------------------------

def test_unbound_pod_with_planned_existing_node_ready_is_anomaly():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)
    # collector-3（计划落点 a1，原有节点）没有绑定记录；绑定日志确认收齐到 300
    upload_bindings(rid, BINDING_LOG_FULL[:2], until=300)

    rep = report(rid).json()
    rows = rows_by_pod(rep)
    c3 = rows["collector-3"]
    assert c3["binding_timing"] == "missing"
    assert c3["actual_binding"] is None
    assert c3["placement_match"] is None
    assert c3["result_code"] == "PLANNED_NODE_READY_BUT_POD_UNBOUND"
    assert c3["node_readiness"] == "existing_node_zero"
    assert c3["actual_node_ready_at_seconds"] == 0
    assert rep["summary"]["anomalies"] == 1
    assert rep["summary"]["pending_verification"] == 0


def test_late_binding_record_still_goes_to_not_bound_branch():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)
    upload_bindings(rid, [
        BINDING_LOG_FULL[0], BINDING_LOG_FULL[1],
        {"pod": "collector-3", "node": "a1", "bound_at_seconds": 350, "zone": "zone-a"},
    ], until=300)

    c3 = rows_by_pod(report(rid).json())["collector-3"]
    assert c3["binding_timing"] == "late"
    assert c3["result_code"] == "PLANNED_NODE_READY_BUT_POD_UNBOUND"
    assert any("350s" in d and "晚于绑定时限 300s" in d for d in c3["details"])


def test_planned_new_node_actually_ready_after_deadline_explains_unbound():
    rid = create_account()
    # 实际节点日志：pool-c-node-2 直到 360s 才 Ready（晚于时限 300）；
    # 节点日志收齐到 400，核对时点取默认 300 仍满足闸门
    upload_nodes(rid, [
        {"node": "pool-b-node-1", "ready_at_seconds": 60, "zone": "zone-b"},
        {"node": "pool-c-node-2", "ready_at_seconds": 360, "zone": "zone-c"},
    ], until=400)
    # collector-2 没有绑定；collector-3 在原有 a1 上正常绑定
    upload_bindings(rid, [BINDING_LOG_FULL[0], BINDING_LOG_FULL[2]], until=300)

    rep = report(rid).json()
    assert rep["node_log_complete_to_checked_at"] is True
    rows = rows_by_pod(rep)
    assert rows["collector-1"]["result_code"] == "MATCH_ON_TIME"
    assert rows["collector-3"]["result_code"] == "MATCH_ON_TIME"
    c2 = rows["collector-2"]
    assert c2["binding_timing"] == "missing"
    assert c2["result_code"] == "PLANNED_NODE_NOT_READY_BY_DEADLINE"
    assert c2["node_readiness"] == "ready_after_deadline"
    assert c2["actual_node_ready_at_seconds"] == 360
    assert rep["summary"]["anomalies"] == 1


def test_unplanned_pod_bindings_are_listed_separately():
    rid = create_account()
    upload_nodes(rid, NODE_LOG_FULL, until=300)
    entries = list(BINDING_LOG_FULL) + [
        {"pod": "collector-extra-9", "node": "x-extra", "bound_at_seconds": 10},
    ]
    upload_bindings(rid, entries, until=300)
    rep = report(rid).json()
    extra = [b for b in rep["unplanned_pod_bindings"] if b["pod"] == "collector-extra-9"]
    assert len(extra) == 1
    assert extra[0]["target_node"] == "x-extra"
    # 计划 Pod 行仍只有 3 个
    assert rep["summary"]["total_pods"] == 3


# ---- 无解方案 / 异常输入 --------------------------------------------------------

INFEASIBLE_PAYLOAD = {
    "max_skew": 1,
    "pending_replicas": 2,
    "pod_cpu_request": 1.0,
    "budget": 100.0,
    "deadline_seconds": 1000,
    "zones": [
        {"name": "zone-a", "bound_replicas": 0},
        {"name": "zone-b", "bound_replicas": 0},
    ],
    "node_pools": [
        {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 1.0,
         "boot_seconds": 10, "cost_per_node": 1.0},
    ],
}


def test_infeasible_plan_creates_account_but_rejects_logs_and_report():
    resp = client.post("/reconciliations", json=INFEASIBLE_PAYLOAD)
    assert resp.status_code == 201
    acc = resp.json()
    rid = acc["reconciliation_id"]
    assert acc["plan_feasible"] is False
    assert acc["reconcilable"] is False
    assert acc["plan"] is None
    assert any("节点池" in b for b in acc["blockers"])

    r = upload_nodes(rid, NODE_LOG_FULL, until=300)
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "PLAN_NOT_FEASIBLE"
    r = upload_bindings(rid, BINDING_LOG_FULL, until=300)
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "PLAN_NOT_FEASIBLE"
    r = report(rid)
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "PLAN_NOT_FEASIBLE"

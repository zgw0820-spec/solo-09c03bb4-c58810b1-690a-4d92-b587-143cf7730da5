"""关键流程测试：绑定、扩容、复查防重复开机、skew/预算/时限无解、入参校验。"""
from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def base_payload(**overrides):
    payload = {
        "deployment_name": "collector",
        "max_skew": 1,
        "pending_replicas": 0,
        "pod_cpu_request": 1.0,
        "budget": 100.0,
        "deadline_seconds": 1000,
        "zones": [
            {"name": "zone-a", "bound_replicas": 0},
            {"name": "zone-b", "bound_replicas": 0},
        ],
        "nodes": [],
        "node_pools": [],
    }
    payload.update(overrides)
    return payload


def test_bind_on_existing_ready_nodes_only():
    """现有 Ready 节点 CPU 足够：不扩容，t=0 绑齐。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=2,
            nodes=[{"name": "a1", "zone": "zone-a", "available_cpu": 2.0}],
            max_skew=3,
        ),
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["feasible"] is True
    assert data["estimated_all_bound_at_seconds"] == 0
    assert data["total_cost"] == 0
    assert data["new_nodes_per_zone"] == {}
    assert len(data["bindings"]) == 2
    assert all(b["node"] == "a1" for b in data["bindings"])


def test_scale_up_across_zones_respecting_max_skew():
    """CPU 不足时按 skew 允许的区扩容，推进时间后只在 Ready 节点上绑定。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=3,
            zones=[
                {"name": "zone-a", "bound_replicas": 1},
                {"name": "zone-b", "bound_replicas": 0},
                {"name": "zone-c", "bound_replicas": 0},
            ],
            nodes=[{"name": "a1", "zone": "zone-a", "available_cpu": 1.0}],
            node_pools=[
                {"name": "pool-b", "zone": "zone-b", "node_available_cpu": 1.0,
                 "boot_seconds": 60, "cost_per_node": 5.0},
                {"name": "pool-c", "zone": "zone-c", "node_available_cpu": 1.0,
                 "boot_seconds": 120, "cost_per_node": 5.0},
            ],
            budget=20.0,
            deadline_seconds=300,
        ),
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["feasible"] is True
    assert data["new_nodes_per_zone"] == {"zone-b": 1, "zone-c": 1}
    assert data["total_cost"] == 10.0
    # zone-c 的新节点 120s 才 Ready，最后一个 Pod 在那时才绑上
    assert data["estimated_all_bound_at_seconds"] == 120
    assert max(b["bound_at_seconds"] for b in data["bindings"]) == 120
    # 绑定只发生在已 Ready 的节点上
    ready_at = {a["node"]: a["ready_at_seconds"] for a in data["scale_actions"]}
    ready_at["a1"] = 0
    for b in data["bindings"]:
        assert b["bound_at_seconds"] >= ready_at[b["node"]]


def test_recheck_does_not_boot_twice_for_same_gap():
    """复查把仍在开机的节点算进容量：一台大节点覆盖多个待绑副本，不重复开机。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=2,
            zones=[{"name": "zone-a", "bound_replicas": 0}],
            node_pools=[
                {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 2.0,
                 "boot_seconds": 100, "cost_per_node": 10.0},
            ],
        ),
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["feasible"] is True
    assert data["new_nodes_per_zone"] == {"zone-a": 1}  # 2 个副本只开 1 台
    assert data["total_cost"] == 10.0
    assert data["estimated_all_bound_at_seconds"] == 100


def test_infeasible_skew_no_pool_in_allowed_zone():
    """skew 允许扩容的区没有节点池：无解、说明阻碍、不新增节点。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=2,
            node_pools=[
                {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 1.0,
                 "boot_seconds": 10, "cost_per_node": 1.0},
            ],
        ),
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["feasible"] is False
    assert data["scale_actions"] == []
    assert data["new_nodes_per_zone"] == {}
    assert data["total_cost"] == 0
    assert any("节点池" in b for b in data["blockers"])
    assert len(data["unbound_pods"]) >= 1


def test_infeasible_budget():
    """预算不足：无解且不新增节点。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=1,
            zones=[{"name": "zone-a", "bound_replicas": 0}],
            node_pools=[
                {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 1.0,
                 "boot_seconds": 10, "cost_per_node": 10.0},
            ],
            budget=5.0,
        ),
    )
    data = resp.json()
    assert data["feasible"] is False
    assert data["scale_actions"] == []
    assert any("预算" in b for b in data["blockers"])


def test_infeasible_deadline():
    """新节点 Ready 时间超过绑定时限：无解。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            pending_replicas=1,
            zones=[{"name": "zone-a", "bound_replicas": 0}],
            node_pools=[
                {"name": "pool-a", "zone": "zone-a", "node_available_cpu": 1.0,
                 "boot_seconds": 100, "cost_per_node": 1.0},
            ],
            deadline_seconds=50,
        ),
    )
    data = resp.json()
    assert data["feasible"] is False
    assert data["scale_actions"] == []
    assert any("时限" in b for b in data["blockers"])


def test_validation_limits():
    """最多 3 个可用区、6 个待绑副本。"""
    resp = client.post(
        "/simulate",
        json=base_payload(
            zones=[{"name": f"zone-{c}", "bound_replicas": 0} for c in "abcd"],
        ),
    )
    assert resp.status_code == 422
    resp = client.post("/simulate", json=base_payload(pending_replicas=7))
    assert resp.status_code == 422


def test_healthz():
    assert client.get("/healthz").json() == {"status": "ok"}

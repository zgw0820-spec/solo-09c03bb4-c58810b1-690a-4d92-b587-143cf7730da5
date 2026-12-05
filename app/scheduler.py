"""扩容演练引擎：事件推进式模拟。

规则要点：
- 拓扑分布约束按 DoNotSchedule + maxSkew 处理：某区绑定后 skew 超过 maxSkew 则不可绑。
- 只在 Ready 节点上绑定 Pod；新节点开机期间不可绑。
- 复查（再次评估缺口）时把仍在开机的节点算进未来容量，不为同一缺口重复开机。
- 受总预算与绑定时限约束；无解时不产出任何新增节点，只说明阻碍。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .models import (
    Binding,
    Event,
    ScaleAction,
    SimulateRequest,
    SimulateResponse,
)


@dataclass
class _Node:
    name: str
    zone: str
    cpu: float  # 剩余可用 CPU


@dataclass
class _Booting:
    name: str
    zone: str
    cpu: float
    ready_at: int
    pool: str
    cost: float


@dataclass
class _State:
    req: SimulateRequest
    t: int = 0
    bound: Dict[str, int] = field(default_factory=dict)
    ready: List[_Node] = field(default_factory=list)
    booting: List[_Booting] = field(default_factory=list)
    pending: List[str] = field(default_factory=list)
    cost_spent: float = 0.0
    bindings: List[Binding] = field(default_factory=list)
    scale_actions: List[ScaleAction] = field(default_factory=list)
    events: List[Event] = field(default_factory=list)
    blockers: List[str] = field(default_factory=list)
    boot_seq: int = 0

    def log(self, message: str) -> None:
        self.events.append(Event(at_seconds=self.t, message=message))


def _skew_ok(bound: Dict[str, int], zone: str, max_skew: int) -> bool:
    """在该区再绑 1 个副本后，skew 是否仍 <= maxSkew。"""
    others = [c for z, c in bound.items() if z != zone]
    min_other = min(others) if others else bound[zone] + 1
    return (bound[zone] + 1) - min_other <= max_skew


def _try_bind_ready(st: _State) -> None:
    """在 Ready 节点上尽量绑定：优先当前副本数最少且 skew 允许的区，区内 best-fit。"""
    req = st.req.pod_cpu_request
    while st.pending:
        candidates = [
            z
            for z in st.bound
            if _skew_ok(st.bound, z, st.req.max_skew)
            and any(n.zone == z and n.cpu >= req for n in st.ready)
        ]
        if not candidates:
            return
        zone = min(candidates, key=lambda z: (st.bound[z], z))
        node = min(
            (n for n in st.ready if n.zone == zone and n.cpu >= req),
            key=lambda n: (n.cpu, n.name),
        )
        node.cpu = round(node.cpu - req, 6)
        pod = st.pending.pop(0)
        st.bound[zone] += 1
        st.bindings.append(Binding(pod=pod, zone=zone, node=node.name, bound_at_seconds=st.t))
        st.log(f"绑定 {pod} -> {node.name}（{zone}），该节点剩余 CPU {node.cpu:g}")


def _simulate_future(st: _State) -> Tuple[int, Dict[str, int]]:
    """复查：把仍在开机的节点也算上，模拟剩余待绑副本未来能绑几个。

    返回 (可绑定数, 绑完后的各区副本数)。后者用于判断"缺口真正在哪个区"：
    扩容决策要基于未来状态的 skew，而不是当前状态，否则会给永远被
    DoNotSchedule 挡住的区反复开机。
    """
    req = st.req.pod_cpu_request
    bound = dict(st.bound)
    cpus: Dict[str, List[float]] = {z: [] for z in bound}
    for n in st.ready:
        cpus[n.zone].append(n.cpu)
    for b in st.booting:
        cpus[b.zone].append(b.cpu)
    placed = 0
    for _ in st.pending:
        candidates = [
            z
            for z in bound
            if _skew_ok(bound, z, st.req.max_skew) and any(c >= req for c in cpus[z])
        ]
        if not candidates:
            break
        zone = min(candidates, key=lambda z: (bound[z], z))
        idx = min(
            (i for i, c in enumerate(cpus[zone]) if c >= req),
            key=lambda i: cpus[zone][i],
        )
        cpus[zone][idx] -= req
        bound[zone] += 1
        placed += 1
    return placed, bound


def _advance_to_next_ready(st: _State) -> None:
    """推进演练时间到下一台节点 Ready，并把它加入 Ready 集合。"""
    nxt = min(b.ready_at for b in st.booting)
    st.t = nxt
    newly = [b for b in st.booting if b.ready_at == nxt]
    st.booting = [b for b in st.booting if b.ready_at != nxt]
    for b in newly:
        st.ready.append(_Node(name=b.name, zone=b.zone, cpu=b.cpu))
        st.log(f"节点 {b.name}（{b.zone}，来自池 {b.pool}）开机完成，进入 Ready")


def _pick_pool(st: _State, future_bound: Dict[str, int]) -> Tuple[Optional[int], List[str]]:
    """选一个节点池开 1 台新节点。skew 按未来状态（含在开机容量绑完后）判断。

    返回 (池索引, 阻碍原因列表)。"""
    req = st.req
    reasons: List[str] = []
    skew_zones = [z for z in future_bound if _skew_ok(future_bound, z, req.max_skew)]
    if not skew_zones:
        cur = ", ".join(f"{z}={c}" for z, c in sorted(future_bound.items()))
        return None, [
            f"DoNotSchedule/maxSkew={req.max_skew} 限制：各区副本将到 {cur}，"
            "任何区再绑都会超 skew，无法通过扩容解决"
        ]
    pools = [(i, p) for i, p in enumerate(req.node_pools) if p.zone in skew_zones]
    if not pools:
        return None, [
            f"skew 允许扩容的区 {sorted(skew_zones)} 没有对应节点池，无法新增节点"
        ]
    fit = [(i, p) for i, p in pools if p.node_available_cpu >= req.pod_cpu_request]
    if not fit:
        return None, [
            f"节点池单台可用 CPU 均小于 Pod 请求 {req.pod_cpu_request:g}，开机也绑不上"
        ]
    in_deadline = [(i, p) for i, p in fit if st.t + p.boot_seconds <= req.deadline_seconds]
    if not in_deadline:
        earliest = min(st.t + p.boot_seconds for _, p in fit)
        return None, [
            f"绑定时限不足：最快新节点 {earliest}s 才 Ready，超过时限 {req.deadline_seconds}s"
        ]
    affordable = [
        (i, p) for i, p in in_deadline if st.cost_spent + p.cost_per_node <= req.budget
    ]
    if not affordable:
        cheapest = min(p.cost_per_node for _, p in in_deadline)
        return None, [
            f"预算不足：还需约 {cheapest:g} 开机，剩余预算 {req.budget - st.cost_spent:g}"
        ]
    # 优先最快 Ready，其次最便宜（稳定排序保证可复现）
    idx, _ = min(affordable, key=lambda ip: (ip[1].boot_seconds, ip[1].cost_per_node, ip[1].name))
    return idx, reasons


def simulate(req: SimulateRequest) -> SimulateResponse:
    st = _State(req=req)
    st.bound = {z.name: z.bound_replicas for z in req.zones}
    st.ready = [_Node(name=n.name, zone=n.zone, cpu=n.available_cpu) for n in req.nodes]
    st.pending = [f"{req.deployment_name}-{i}" for i in range(1, req.pending_replicas + 1)]
    st.log(
        f"演练开始：待绑 {len(st.pending)} 个副本，maxSkew={req.max_skew}，"
        f"预算 {req.budget:g}，时限 {req.deadline_seconds}s"
    )

    for _ in range(1000):  # 每次迭代要么绑一个 Pod、要么开一台机、要么推进时间，必然收敛
        _try_bind_ready(st)
        if not st.pending:
            break
        placeable, future_bound = _simulate_future(st)
        if placeable == len(st.pending):
            # 复查：现有 Ready + 仍在开机的节点足以覆盖剩余缺口，不再开机，只推进时间
            st.log(f"复查：{len(st.booting)} 台节点仍在开机，足以覆盖剩余缺口，等待 Ready")
            _advance_to_next_ready(st)
            continue
        idx, reasons = _pick_pool(st, future_bound)
        if idx is None:
            st.blockers.extend(reasons)
            break
        pool = req.node_pools[idx]
        st.boot_seq += 1
        name = f"{pool.name}-node-{st.boot_seq}"
        ready_at = st.t + pool.boot_seconds
        st.cost_spent = round(st.cost_spent + pool.cost_per_node, 6)
        st.booting.append(
            _Booting(
                name=name,
                zone=pool.zone,
                cpu=pool.node_available_cpu,
                ready_at=ready_at,
                pool=pool.name,
                cost=pool.cost_per_node,
            )
        )
        st.scale_actions.append(
            ScaleAction(
                pool=pool.name,
                zone=pool.zone,
                node=name,
                ready_at_seconds=ready_at,
                cost=pool.cost_per_node,
            )
        )
        st.log(
            f"现有及在开机容量不足，从池 {pool.name} 在 {pool.zone} 扩容 {name}，"
            f"预计 {ready_at}s Ready，费用 {pool.cost_per_node:g}"
        )
    else:  # pragma: no cover - 防御性兜底
        st.blockers.append("内部错误：演练未在限定步数内收敛")

    feasible = not st.pending and not st.blockers
    new_per_zone: Dict[str, int] = {}
    for a in st.scale_actions:
        new_per_zone[a.zone] = new_per_zone.get(a.zone, 0) + 1

    if feasible:
        st.log(f"全部副本绑齐于 t={st.t}s，总费用 {st.cost_spent:g}")
        return SimulateResponse(
            feasible=True,
            deployment=req.deployment_name,
            estimated_all_bound_at_seconds=st.t,
            total_cost=st.cost_spent,
            new_nodes_per_zone=new_per_zone,
            scale_actions=st.scale_actions,
            bindings=st.bindings,
            events=st.events,
        )

    # 无解：按需求不新增节点，只说明阻碍
    st.log("演练无解：不产出新增节点计划")
    return SimulateResponse(
        feasible=False,
        deployment=req.deployment_name,
        blockers=st.blockers,
        unbound_pods=list(st.pending),
        events=st.events,
    )

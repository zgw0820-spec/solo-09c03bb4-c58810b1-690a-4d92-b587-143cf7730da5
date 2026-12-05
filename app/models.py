"""请求/响应模型：跨区监控采集器 Pending Pod 扩容演练。"""
from __future__ import annotations

from typing import Dict, List, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

MAX_ZONES = 3
MAX_PENDING = 6


class ZoneState(BaseModel):
    """一个可用区及其已绑定的采集器副本数。"""

    name: str = Field(..., min_length=1)
    bound_replicas: int = Field(..., ge=0)


class Node(BaseModel):
    """现有 Ready 节点及其可用 CPU。"""

    name: str = Field(..., min_length=1)
    zone: str = Field(..., min_length=1)
    available_cpu: float = Field(..., ge=0)


class NodePool(BaseModel):
    """节点池：所在区、单台新节点可用 CPU、开机用时、单台费用。"""

    name: str = Field(..., min_length=1)
    zone: str = Field(..., min_length=1)
    node_available_cpu: float = Field(..., gt=0)
    boot_seconds: int = Field(..., ge=0)
    cost_per_node: float = Field(..., ge=0)


class SimulateRequest(BaseModel):
    """一次演练的完整输入：一个 Deployment + 拓扑分布约束 + 预算/时限。"""

    deployment_name: str = Field(default="collector", min_length=1)
    max_skew: int = Field(..., ge=1, description="拓扑分布约束 maxSkew（DoNotSchedule）")
    pending_replicas: int = Field(..., ge=0, le=MAX_PENDING, description="待绑定副本数（<=6）")
    pod_cpu_request: float = Field(..., gt=0, description="单 Pod 的 CPU 请求")
    budget: float = Field(..., ge=0, description="本次演练总预算")
    deadline_seconds: int = Field(..., ge=0, description="绑定时限（秒），所有 Pod 须在此前绑齐")
    zones: List[ZoneState] = Field(..., min_length=1, max_length=MAX_ZONES)
    nodes: List[Node] = Field(default_factory=list)
    node_pools: List[NodePool] = Field(default_factory=list)

    @field_validator("zones")
    @classmethod
    def _unique_zone_names(cls, zones: List[ZoneState]) -> List[ZoneState]:
        names = [z.name for z in zones]
        if len(names) != len(set(names)):
            raise ValueError("可用区名称不能重复")
        return zones

    @model_validator(mode="after")
    def _zones_consistent(self) -> "SimulateRequest":
        zone_names = {z.name for z in self.zones}
        for n in self.nodes:
            if n.zone not in zone_names:
                raise ValueError(f"节点 {n.name} 所在区 {n.zone} 未在 zones 中声明")
        for p in self.node_pools:
            if p.zone not in zone_names:
                raise ValueError(f"节点池 {p.name} 所在区 {p.zone} 未在 zones 中声明")
        pool_names = [p.name for p in self.node_pools]
        if len(pool_names) != len(set(pool_names)):
            raise ValueError("节点池名称不能重复")
        node_names = [n.name for n in self.nodes]
        if len(node_names) != len(set(node_names)):
            raise ValueError("节点名称不能重复")
        return self


class Binding(BaseModel):
    """一次 Pod 绑定结果。"""

    pod: str
    zone: str
    node: str
    bound_at_seconds: int


class ScaleAction(BaseModel):
    """一次扩容动作：从哪个节点池、在哪个区、开了几号机、何时 Ready、费用。"""

    pool: str
    zone: str
    node: str
    ready_at_seconds: int
    cost: float


class Event(BaseModel):
    """演练时间线上的一条记录。"""

    at_seconds: int
    message: str


class SimulateResponse(BaseModel):
    feasible: bool
    deployment: str
    estimated_all_bound_at_seconds: Optional[int] = None
    total_cost: float = 0.0
    new_nodes_per_zone: Dict[str, int] = Field(default_factory=dict)
    scale_actions: List[ScaleAction] = Field(default_factory=list)
    bindings: List[Binding] = Field(default_factory=list)
    unbound_pods: List[str] = Field(default_factory=list)
    blockers: List[str] = Field(default_factory=list)
    events: List[Event] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# 对账（reconciliation）：建账 + 两份日志分批录入 + 逐 Pod 核对报告
# ---------------------------------------------------------------------------

class NodeReadyLogEntry(BaseModel):
    """节点首次 Ready 日志中的一条；时间为从演练开始算起的秒数。"""

    node: str = Field(..., min_length=1)
    ready_at_seconds: int = Field(..., ge=0)
    zone: Optional[str] = None


class PodBindingLogEntry(BaseModel):
    """Pod 首次绑定日志中的一条：Pod、实际落点节点、首次绑定时刻。"""

    pod: str = Field(..., min_length=1)
    node: str = Field(..., min_length=1, description="实际绑定节点（可以是计划外节点）")
    bound_at_seconds: int = Field(..., ge=0)
    zone: Optional[str] = None


class NodeLogBatchRequest(BaseModel):
    """节点 Ready 日志的一批补录；collected_until_seconds 声明本批确认收齐到的时刻。"""

    batch_id: Optional[str] = Field(default=None, max_length=128)
    collected_until_seconds: int = Field(..., ge=0)
    entries: List[NodeReadyLogEntry] = Field(default_factory=list)


class BindingLogBatchRequest(BaseModel):
    """Pod 绑定日志的一批补录；collected_until_seconds 声明本批确认收齐到的时刻。"""

    batch_id: Optional[str] = Field(default=None, max_length=128)
    collected_until_seconds: int = Field(..., ge=0)
    entries: List[PodBindingLogEntry] = Field(default_factory=list)


class LogEntryOut(BaseModel):
    """台账中合并后的一条日志记录（节点以 node 为键，绑定以 pod 为键）。"""

    key: str
    at_seconds: int
    node: Optional[str] = None
    pod: Optional[str] = None
    target_node: Optional[str] = None
    zone: Optional[str] = None
    batch_id: str


class BatchOut(BaseModel):
    batch_id: str
    seq: int
    collected_until_seconds: int
    entry_count: int


class LedgerState(BaseModel):
    """一份日志台账的当前状态：收齐时刻高水位 + 合并记录 + 已受理批次。"""

    kind: str
    collected_until_seconds: Optional[int] = None
    entry_count: int = 0
    entries: List[LogEntryOut] = Field(default_factory=list)
    batches: List[BatchOut] = Field(default_factory=list)


class BatchUploadResponse(BaseModel):
    accepted: bool = True
    replay: bool = False
    kind: str
    message: str
    ledger: LedgerState


class PlannedPodAccount(BaseModel):
    """建账时按 /simulate 可行方案确定的单个 Pod 计划落点。"""

    pod: str
    planned_zone: str
    planned_node: str
    planned_bound_at_seconds: int


class PlannedNodeAccount(BaseModel):
    """计划节点：原有节点按 0s Ready，扩容节点取 scale_actions 的预计 Ready 时刻。"""

    node: str
    zone: str
    ready_at_seconds: int
    source: str  # existing_node | scale_action
    pool: Optional[str] = None


class PlanAccount(BaseModel):
    deployment: str
    deadline_seconds: int
    max_skew: int
    estimated_all_bound_at_seconds: Optional[int] = None
    total_cost: float = 0.0
    new_nodes_per_zone: Dict[str, int] = Field(default_factory=dict)
    planned_pods: List[PlannedPodAccount] = Field(default_factory=list)
    planned_nodes: List[PlannedNodeAccount] = Field(default_factory=list)
    scale_actions: List[ScaleAction] = Field(default_factory=list)


class ReconciliationAccount(BaseModel):
    reconciliation_id: str
    plan_feasible: bool
    reconcilable: bool
    blockers: List[str] = Field(default_factory=list)
    request: SimulateRequest
    plan: Optional[PlanAccount] = None
    node_log: LedgerState
    binding_log: LedgerState


class AccountSummary(BaseModel):
    reconciliation_id: str
    plan_feasible: bool
    reconcilable: bool
    deployment: str
    deadline_seconds: int
    node_collected_until_seconds: Optional[int] = None
    binding_collected_until_seconds: Optional[int] = None
    node_entries: int = 0
    binding_entries: int = 0


class ActualBindingInfo(BaseModel):
    node: str
    bound_at_seconds: int
    zone: Optional[str] = None


class PodReconciliationRow(BaseModel):
    """按 Pod 列出的计划落点 / 实际落点 / 对账结果。"""

    pod: str
    planned_zone: str
    planned_node: str
    planned_bound_at_seconds: int
    actual_binding: Optional[ActualBindingInfo] = None
    binding_timing: str  # on_time | late | missing
    actual_node_ready_at_seconds: Optional[int] = None
    node_readiness: str
    placement_match: Optional[bool] = None
    result_code: str
    result_label: str
    details: List[str] = Field(default_factory=list)


class ReconciliationSummary(BaseModel):
    total_pods: int
    matched: int = 0
    placement_drift: int = 0
    anomalies: int = 0
    pending_verification: int = 0
    conclusive: int = 0
    all_conclusive: bool = False
    by_result: Dict[str, int] = Field(default_factory=dict)


class ReconciliationReport(BaseModel):
    reconciliation_id: str
    checked_at_seconds: int
    deadline_seconds: int
    binding_log_complete_to_deadline: bool
    node_log_complete_to_checked_at: bool
    rows: List[PodReconciliationRow] = Field(default_factory=list)
    unplanned_node_records: List[LogEntryOut] = Field(default_factory=list)
    unplanned_pod_bindings: List[LogEntryOut] = Field(default_factory=list)
    summary: ReconciliationSummary

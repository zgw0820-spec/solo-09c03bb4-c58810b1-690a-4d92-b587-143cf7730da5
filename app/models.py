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

"""对账引擎：提交原扩容参数建账，分批录入两份日志，逐 Pod 核对落点与绑定时限。

核心规则（对应值班对账需求）：
- 建账复用 ``scheduler.simulate`` 的可行方案：每个计划 Pod 的计划落点（计划节点）
  与计划绑定时刻来自 /simulate 的 bindings；扩容节点的预计 Ready 时刻来自
  scale_actions；请求中的原有节点一律视为演练 0s Ready。
- 两份日志相互独立、可分批补录，各自维护 ``collected_until``（已确认收齐时刻）
  高水位，只能向前推进。
- 收齐时刻之前（at_seconds <= 高水位）的时段视为已确认：只接受与台账完全一致的
  原样重传；批内出现“新增键”或“字段改动”时整批退回（409），台账记录、收齐时刻
  与结论均不变。
- 报告判定：
  * 按时绑定（实际首次绑定时刻 <= deadline）：查实际节点在绑定时刻是否已有
    Ready 记录；实际节点是原有节点时按 0s Ready 规则直接成立；是新节点时要求
    节点日志收齐到核对时点 checked_at，否则该 Pod 标“待核验”。
  * 时限内未绑（无 <= deadline 的绑定记录，或只有超时后的迟绑记录）：先要求绑定
    日志收齐到 deadline，否则待核验；收齐后查计划节点到 deadline 是否 Ready
    （原有节点按 0s）；节点日志同样要收齐到 checked_at。
- 节点日志允许出现计划外节点；绑定日志允许出现计划外 Pod，报告单独列出。

服务为单进程内存台账（与 /simulate 的无状态模拟一致），重启即清空。
"""
from __future__ import annotations

import hashlib
import json
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from fastapi import HTTPException

from .models import (
    AccountSummary,
    ActualBindingInfo,
    BatchOut,
    BatchUploadResponse,
    BindingLogBatchRequest,
    LedgerState,
    LogEntryOut,
    NodeLogBatchRequest,
    PlanAccount,
    PlannedNodeAccount,
    PlannedPodAccount,
    PodReconciliationRow,
    ReconciliationAccount,
    ReconciliationReport,
    ReconciliationSummary,
    SimulateRequest,
    SimulateResponse,
)
from .scheduler import simulate

# ---- 对账结论码 -------------------------------------------------------------

MATCH_ON_TIME = "MATCH_ON_TIME"
DRIFT_ON_TIME = "DRIFT_ON_TIME"
ACTUAL_NODE_NOT_READY = "ACTUAL_NODE_NOT_READY_AT_BINDING"
PLANNED_READY_BUT_UNBOUND = "PLANNED_NODE_READY_BUT_POD_UNBOUND"
PLANNED_NOT_READY_BY_DEADLINE = "PLANNED_NODE_NOT_READY_BY_DEADLINE"
PENDING_VERIFICATION = "PENDING_VERIFICATION"

RESULT_LABELS: Dict[str, str] = {
    MATCH_ON_TIME: "一致：按时绑定，实际落点与计划节点相同，且绑定时实际节点已 Ready",
    DRIFT_ON_TIME: "落点漂移：按时绑定到其他节点（含计划外节点），该节点绑定时已 Ready",
    ACTUAL_NODE_NOT_READY: "异常：按时绑定，但实际节点在绑定时没有可证明的 Ready 记录",
    PLANNED_READY_BUT_UNBOUND: "异常：时限内未绑，计划节点到时限已 Ready",
    PLANNED_NOT_READY_BY_DEADLINE: "异常：时限内未绑，计划节点到时限未 Ready",
    PENDING_VERIFICATION: "待核验：日志收齐范围不足，无法得出定论",
}

_NODE_KIND = "node_ready"
_BINDING_KIND = "pod_binding"


class ReconcileConflict(HTTPException):
    """整批退回等业务冲突；detail 为结构化错误体。"""

    def __init__(self, code: str, message: str, extra: Optional[Dict[str, Any]] = None,
                 status_code: int = 409) -> None:
        detail: Dict[str, Any] = {"code": code, "message": message}
        if extra:
            detail.update(extra)
        super().__init__(status_code=status_code, detail=detail)


@dataclass
class _NodeRecord:
    node: str
    ready_at: int
    zone: Optional[str]
    batch_id: str


@dataclass
class _BindingRecord:
    pod: str
    node: str
    bound_at: int
    zone: Optional[str]
    batch_id: str


@dataclass
class _BatchInfo:
    batch_id: str
    seq: int
    collected_until: int
    entry_count: int
    payload_hash: str


@dataclass
class _Account:
    rid: str
    request: SimulateRequest
    sim: SimulateResponse
    lock: threading.RLock = field(default_factory=threading.RLock)
    node_records: Dict[str, _NodeRecord] = field(default_factory=dict)
    binding_records: Dict[str, _BindingRecord] = field(default_factory=dict)
    node_cutoff: Optional[int] = None
    binding_cutoff: Optional[int] = None
    node_batches: List[_BatchInfo] = field(default_factory=list)
    binding_batches: List[_BatchInfo] = field(default_factory=list)
    node_batch_hashes: Dict[str, str] = field(default_factory=dict)
    binding_batch_hashes: Dict[str, str] = field(default_factory=dict)
    seq: int = 0
    rejected_attempts: List[Dict[str, Any]] = field(default_factory=list)


@dataclass
class _NodeCheck:
    status: str
    ready_at: Optional[int] = None
    satisfied: Optional[bool] = None  # Ready 时刻是否满足所查阈值；待核验时为 None
    pending: bool = False
    details: List[str] = field(default_factory=list)


def _entry_canonical(kind: str, entry: Any) -> str:
    if kind == _NODE_KIND:
        return json.dumps(
            {"node": entry.node, "ready_at_seconds": entry.ready_at_seconds,
             "zone": entry.zone},
            sort_keys=True, ensure_ascii=False, separators=(",", ":"),
        )
    return json.dumps(
        {"pod": entry.pod, "node": entry.node,
         "bound_at_seconds": entry.bound_at_seconds, "zone": entry.zone},
        sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    )


def _batch_payload_hash(kind: str, batch: Any) -> str:
    return hashlib.sha256(
        "|".join([kind, str(batch.collected_until_seconds),
                  json.dumps([json.loads(_entry_canonical(kind, e)) for e in batch.entries],
                             sort_keys=True, ensure_ascii=False)]).encode("utf-8")
    ).hexdigest()


class ReconcileStore:
    """内存台账仓库；每个账号一把锁，批量受理在锁内完成“先校验后提交”。"""

    def __init__(self) -> None:
        self._accounts: Dict[str, _Account] = {}
        self._global_lock = threading.RLock()

    # ---- 建账 / 查询 -------------------------------------------------------

    def create_account(self, req: SimulateRequest) -> _Account:
        sim = simulate(req)  # 与 /simulate 完全同一引擎、同一套可行方案
        rid = "rec-" + uuid.uuid4().hex[:12]
        acct = _Account(rid=rid, request=req, sim=sim)
        with self._global_lock:
            self._accounts[rid] = acct
        return acct

    def get_account(self, rid: str) -> _Account:
        acct = self._accounts.get(rid)
        if acct is None:
            raise HTTPException(
                status_code=404,
                detail={"code": "RECONCILIATION_NOT_FOUND",
                        "message": f"对账台账 {rid} 不存在"},
            )
        return acct

    def list_summaries(self) -> List[AccountSummary]:
        with self._global_lock:
            accts = list(self._accounts.values())
        return [
            AccountSummary(
                reconciliation_id=a.rid,
                plan_feasible=a.sim.feasible,
                reconcilable=a.sim.feasible,
                deployment=a.request.deployment_name,
                deadline_seconds=a.request.deadline_seconds,
                node_collected_until_seconds=a.node_cutoff,
                binding_collected_until_seconds=a.binding_cutoff,
                node_entries=len(a.node_records),
                binding_entries=len(a.binding_records),
            )
            for a in sorted(accts, key=lambda x: x.rid)
        ]

    def account_out(self, acct: _Account) -> ReconciliationAccount:
        plan: Optional[PlanAccount] = None
        if acct.sim.feasible:
            planned_pods = [
                PlannedPodAccount(
                    pod=b.pod, planned_zone=b.zone, planned_node=b.node,
                    planned_bound_at_seconds=b.bound_at_seconds,
                )
                for b in acct.sim.bindings
            ]
            planned_nodes: Dict[str, PlannedNodeAccount] = {}
            for n in acct.request.nodes:
                planned_nodes[n.name] = PlannedNodeAccount(
                    node=n.name, zone=n.zone, ready_at_seconds=0,
                    source="existing_node",
                )
            for a in acct.sim.scale_actions:
                planned_nodes[a.node] = PlannedNodeAccount(
                    node=a.node, zone=a.zone, ready_at_seconds=a.ready_at_seconds,
                    source="scale_action", pool=a.pool,
                )
            plan = PlanAccount(
                deployment=acct.sim.deployment,
                deadline_seconds=acct.request.deadline_seconds,
                max_skew=acct.request.max_skew,
                estimated_all_bound_at_seconds=acct.sim.estimated_all_bound_at_seconds,
                total_cost=acct.sim.total_cost,
                new_nodes_per_zone=acct.sim.new_nodes_per_zone,
                planned_pods=planned_pods,
                planned_nodes=list(planned_nodes.values()),
                scale_actions=acct.sim.scale_actions,
            )
        return ReconciliationAccount(
            reconciliation_id=acct.rid,
            plan_feasible=acct.sim.feasible,
            reconcilable=acct.sim.feasible,
            blockers=list(acct.sim.blockers),
            request=acct.request,
            plan=plan,
            node_log=self._ledger_out(acct, _NODE_KIND),
            binding_log=self._ledger_out(acct, _BINDING_KIND),
        )

    # ---- 日志批量录入 ------------------------------------------------------

    def upload_node_batch(self, rid: str, batch: NodeLogBatchRequest) -> BatchUploadResponse:
        ledger, replay = self._upload(rid, _NODE_KIND, batch)
        msg = (
            "批次为已确认时段的原样重传，台账不变"
            if replay else
            f"节点 Ready 日志批次已受理，节点台账收齐时刻推进到 "
            f"{ledger.collected_until_seconds}s，共 {ledger.entry_count} 条记录"
        )
        return BatchUploadResponse(kind=_NODE_KIND, replay=replay, ledger=ledger, message=msg)

    def upload_binding_batch(self, rid: str, batch: BindingLogBatchRequest) -> BatchUploadResponse:
        ledger, replay = self._upload(rid, _BINDING_KIND, batch)
        msg = (
            "批次为已确认时段的原样重传，台账不变"
            if replay else
            f"Pod 绑定日志批次已受理，绑定台账收齐时刻推进到 "
            f"{ledger.collected_until_seconds}s，共 {ledger.entry_count} 条记录"
        )
        return BatchUploadResponse(kind=_BINDING_KIND, replay=replay, ledger=ledger, message=msg)

    def _upload(self, rid: str, kind: str, batch: Any) -> Tuple[LedgerState, bool]:
        acct = self.get_account(rid)
        with acct.lock:
            if not acct.sim.feasible:
                raise ReconcileConflict(
                    "PLAN_NOT_FEASIBLE",
                    "原扩容参数的 /simulate 方案无解，未形成可行方案，不能建账对账",
                    {"blockers": list(acct.sim.blockers)},
                    status_code=409,
                )

            entries: List[Any] = list(batch.entries)
            payload_hash = _batch_payload_hash(kind, batch)
            batch_hashes = (
                acct.node_batch_hashes if kind == _NODE_KIND else acct.binding_batch_hashes
            )
            batches = acct.node_batches if kind == _NODE_KIND else acct.binding_batches
            cutoff = acct.node_cutoff if kind == _NODE_KIND else acct.binding_cutoff
            records = acct.node_records if kind == _NODE_KIND else acct.binding_records

            # 1) 客户端 batch_id 幂等：同 id 同内容视为原样重放；同 id 不同内容冲突
            if batch.batch_id:
                prev_hash = batch_hashes.get(batch.batch_id)
                if prev_hash is not None:
                    if prev_hash == payload_hash:
                        return self._ledger_out(acct, kind), True
                    raise ReconcileConflict(
                        "BATCH_ID_CONFLICT",
                        f"batch_id={batch.batch_id} 已受理过，但本次内容与原批次不同；"
                        "批次 id 不可复用为不同内容",
                        {"batch_id": batch.batch_id},
                    )

            key_of = (lambda e: e.node) if kind == _NODE_KIND else (lambda e: e.pod)

            # 2) 同一批内同一键的记录必须一致（首次 Ready / 首次绑定只有一条事实）
            seen_in_batch: Dict[str, str] = {}
            for e in entries:
                k = key_of(e)
                canon = _entry_canonical(kind, e)
                if k in seen_in_batch and seen_in_batch[k] != canon:
                    self._reject(
                        acct, kind, batch, "SAME_BATCH_RECORD_CONFLICT",
                        f"同一批内键 {k} 出现两条不一致的首次记录，整批退回",
                        [{"key": k}],
                    )
                seen_in_batch[k] = canon

            # 3) 收齐时刻只能向前推进
            new_cutoff = batch.collected_until_seconds
            if cutoff is not None and new_cutoff < cutoff:
                self._reject(
                    acct, kind, batch, "COLLECTED_UNTIL_REGRESSED",
                    f"收齐时刻只能向前推进：台账已确认到 {cutoff}s，"
                    f"本批却声明 {new_cutoff}s，整批退回",
                    {"current_collected_until_seconds": cutoff,
                     "incoming_collected_until_seconds": new_cutoff},
                )

            # 4) 已确认时段（at <= 当前高水位）只接受原样重传
            conflicts: List[Dict[str, Any]] = []
            for e in entries:
                at = e.ready_at_seconds if kind == _NODE_KIND else e.bound_at_seconds
                if cutoff is None or at > cutoff:
                    continue  # 尚未确认的时段：可补录、可更正
                k = key_of(e)
                old = records.get(k)
                incoming = self._entry_dict(kind, e)
                if old is None:
                    conflicts.append({
                        "type": "NEW_RECORD_IN_CONFIRMED_WINDOW",
                        "key": k, "at_seconds": at, "incoming": incoming,
                        "message": f"键 {k} 的事件时刻 {at}s 落在已确认时段 "
                                   f"[0, {cutoff}s]，台账中没有对应记录，属于新增",
                    })
                elif not self._record_matches(kind, old, e):
                    conflicts.append({
                        "type": "CHANGED_RECORD_IN_CONFIRMED_WINDOW",
                        "key": k, "at_seconds": at,
                        "existing": self._record_dict(kind, old),
                        "incoming": incoming,
                        "message": f"键 {k} 在已确认时段 [0, {cutoff}s] 的记录被改动",
                    })
            if conflicts:
                self._reject(
                    acct, kind, batch, "BATCH_CONTENT_CONFLICT",
                    "已确认时段只接受原样重传：本批在已收齐时段内发现新增或改动，"
                    "整批退回；台账记录、收齐时刻与对账结论均保持不变",
                    {"conflicts": conflicts,
                     "current_collected_until_seconds": cutoff},
                )

            # 5) 全部校验通过：一次性提交
            acct.seq += 1
            bid = batch.batch_id or f"{_kind_prefix(kind)}-batch-{acct.seq}"
            for e in entries:
                if kind == _NODE_KIND:
                    acct.node_records[e.node] = _NodeRecord(
                        node=e.node, ready_at=e.ready_at_seconds,
                        zone=e.zone, batch_id=bid,
                    )
                else:
                    acct.binding_records[e.pod] = _BindingRecord(
                        pod=e.pod, node=e.node, bound_at=e.bound_at_seconds,
                        zone=e.zone, batch_id=bid,
                    )
            if kind == _NODE_KIND:
                acct.node_cutoff = new_cutoff
            else:
                acct.binding_cutoff = new_cutoff
            batches.append(_BatchInfo(
                batch_id=bid, seq=acct.seq, collected_until=int(new_cutoff),
                entry_count=len(entries), payload_hash=payload_hash,
            ))
            if batch.batch_id:
                batch_hashes[batch.batch_id] = payload_hash
            return self._ledger_out(acct, kind), False

    def _reject(self, acct: _Account, kind: str, batch: Any, code: str,
                message: str, extra: Optional[Dict[str, Any]] = None) -> None:
        """登记一次退回审计并抛出 409；不触碰任何台账记录与收齐时刻。"""
        attempt = {
            "code": code, "kind": kind,
            "batch_id": batch.batch_id,
            "collected_until_seconds": batch.collected_until_seconds,
            "entry_count": len(batch.entries),
            "message": message,
        }
        if extra:
            attempt.update(extra)
        acct.rejected_attempts.append(attempt)
        raise ReconcileConflict(code, message, extra)

    # ---- 报告 --------------------------------------------------------------

    def build_report(self, rid: str, checked_at: Optional[int]) -> ReconciliationReport:
        acct = self.get_account(rid)
        with acct.lock:
            if not acct.sim.feasible:
                raise ReconcileConflict(
                    "PLAN_NOT_FEASIBLE",
                    "原扩容参数的 /simulate 方案无解，没有可行方案与时限可核对",
                    {"blockers": list(acct.sim.blockers)},
                    status_code=409,
                )
            req = acct.request
            deadline = req.deadline_seconds
            if checked_at is None:
                checked_at = deadline  # 默认核对时点 = 绑定时限
            node_complete = (
                acct.node_cutoff is not None and acct.node_cutoff >= checked_at
            )
            binding_complete_to_deadline = (
                acct.binding_cutoff is not None and acct.binding_cutoff >= deadline
            )
            original_nodes = {n.name: n for n in req.nodes}
            planned_node_names = {a.node for a in acct.sim.scale_actions} | set(original_nodes)
            planned_pod_names = {b.pod for b in acct.sim.bindings}

            rows: List[PodReconciliationRow] = []
            for b in acct.sim.bindings:
                rows.append(self._evaluate_pod(
                    acct, pod=b.pod, planned_zone=b.zone, planned_node=b.node,
                    planned_at=b.bound_at_seconds, deadline=deadline,
                    checked_at=checked_at, node_complete=node_complete,
                    binding_complete=binding_complete_to_deadline,
                    original_nodes=original_nodes,
                    planned_node_names=planned_node_names,
                ))

            unplanned_nodes = [
                self._node_entry_out(r)
                for r in sorted(acct.node_records.values(), key=lambda r: (r.ready_at, r.node))
                if r.node not in planned_node_names
            ]
            unplanned_pods = [
                self._binding_entry_out(r)
                for r in sorted(acct.binding_records.values(), key=lambda r: (r.bound_at, r.pod))
                if r.pod not in planned_pod_names
            ]

            by_result: Dict[str, int] = {}
            for r in rows:
                by_result[r.result_code] = by_result.get(r.result_code, 0) + 1
            pending = by_result.get(PENDING_VERIFICATION, 0)
            anomalies = sum(
                by_result.get(code, 0)
                for code in (ACTUAL_NODE_NOT_READY, PLANNED_READY_BUT_UNBOUND,
                             PLANNED_NOT_READY_BY_DEADLINE)
            )
            matched = by_result.get(MATCH_ON_TIME, 0)
            drift = by_result.get(DRIFT_ON_TIME, 0)
            summary = ReconciliationSummary(
                total_pods=len(rows),
                matched=matched,
                placement_drift=drift,
                anomalies=anomalies,
                pending_verification=pending,
                conclusive=len(rows) - pending,
                all_conclusive=pending == 0,
                by_result=dict(sorted(by_result.items())),
            )
            return ReconciliationReport(
                reconciliation_id=acct.rid,
                checked_at_seconds=checked_at,
                deadline_seconds=deadline,
                binding_log_complete_to_deadline=binding_complete_to_deadline,
                node_log_complete_to_checked_at=node_complete,
                rows=rows,
                unplanned_node_records=unplanned_nodes,
                unplanned_pod_bindings=unplanned_pods,
                summary=summary,
            )

    def _evaluate_pod(
        self,
        acct: _Account,
        *,
        pod: str,
        planned_zone: str,
        planned_node: str,
        planned_at: int,
        deadline: int,
        checked_at: int,
        node_complete: bool,
        binding_complete: bool,
        original_nodes: Dict[str, Any],
        planned_node_names: set,
    ) -> PodReconciliationRow:
        details: List[str] = []
        ab = acct.binding_records.get(pod)
        actual = (
            ActualBindingInfo(node=ab.node, bound_at_seconds=ab.bound_at, zone=ab.zone)
            if ab is not None else None
        )
        if ab is None:
            timing = "missing"
        elif ab.bound_at <= deadline:
            timing = "on_time"
        else:
            timing = "late"

        placement_match: Optional[bool] = None
        ready_at: Optional[int] = None
        node_readiness = "not_checked"
        result: str

        if timing == "on_time":
            check = self._check_actual_node_at_binding(
                acct=acct, actual_node=ab.node, bound_at=ab.bound_at,
                checked_at=checked_at, node_complete=node_complete,
                original_nodes=original_nodes,
            )
            ready_at = check.ready_at
            node_readiness = check.status
            details.extend(check.details)
            placement_match = ab.node == planned_node
            if check.pending:
                result = PENDING_VERIFICATION
            elif not check.satisfied:
                result = ACTUAL_NODE_NOT_READY
                details.append(
                    f"对账判定：Pod {pod} 虽在时限内于 {ab.bound_at}s 绑定到 "
                    f"{ab.node}，但该节点在绑定时刻没有 Ready 记录")
            elif placement_match:
                result = MATCH_ON_TIME
                details.append(
                    f"计划落点 {planned_node}（{planned_zone}）与实际落点一致；"
                    f"实际节点 {ab.node} 于 {ready_at}s Ready，不晚于绑定时刻 "
                    f"{ab.bound_at}s")
            else:
                result = DRIFT_ON_TIME
                extra = "，且为节点日志中的计划外节点" if ab.node not in planned_node_names else ""
                details.append(
                    f"计划落点为 {planned_node}（{planned_zone}），实际绑定到 "
                    f"{ab.node}{extra}；该节点于 {ready_at}s Ready，不晚于绑定时刻 "
                    f"{ab.bound_at}s，落点漂移但绑定时刻容量真实")
        else:
            if timing == "late":
                details.append(
                    f"绑定日志显示 {pod} 首次绑定发生在 {ab.bound_at}s，"
                    f"晚于绑定时限 {deadline}s，属于时限内未绑")
            else:
                details.append(f"绑定日志中没有 Pod {pod} 的首次绑定记录")
            if not binding_complete:
                result = PENDING_VERIFICATION
                details.append(
                    f"绑定日志仅确认收齐到 {acct.binding_cutoff}s，未收齐到时限 "
                    f"{deadline}s；无法排除 {deadline}s 前存在未录入绑定，暂标待核验")
            else:
                check = self._check_planned_node_by_deadline(
                    acct=acct, planned_node=planned_node, deadline=deadline,
                    checked_at=checked_at, node_complete=node_complete,
                    original_nodes=original_nodes,
                )
                ready_at = check.ready_at
                node_readiness = check.status
                details.extend(check.details)
                if check.pending:
                    result = PENDING_VERIFICATION
                elif check.satisfied:
                    result = PLANNED_READY_BUT_UNBOUND
                    details.append(
                        f"对账判定：计划节点 {planned_node} 到时限 {deadline}s 已 Ready"
                        f"（{ready_at}s），但 Pod {pod} 时限内未绑定，属于调度/录入异常")
                else:
                    result = PLANNED_NOT_READY_BY_DEADLINE
                    when = f"，日志显示其 {ready_at}s 才 Ready" if ready_at is not None else "（完整节点日志中无 Ready 记录）"
                    details.append(
                        f"对账判定：计划节点 {planned_node} 到时限 {deadline}s 未就绪{when}，"
                        f"可解释 Pod {pod} 时限内未绑")

        return PodReconciliationRow(
            pod=pod,
            planned_zone=planned_zone,
            planned_node=planned_node,
            planned_bound_at_seconds=planned_at,
            actual_binding=actual,
            binding_timing=timing,
            actual_node_ready_at_seconds=ready_at,
            node_readiness=node_readiness,
            placement_match=placement_match,
            result_code=result,
            result_label=RESULT_LABELS[result],
            details=details,
        )

    def _check_actual_node_at_binding(
        self, *, acct: _Account, actual_node: str, bound_at: int,
        checked_at: int, node_complete: bool, original_nodes: Dict[str, Any],
    ) -> _NodeCheck:
        """按时绑定分支：实际节点在 bound_at 时是否已有 Ready 记录。"""
        if actual_node in original_nodes:
            rec = acct.node_records.get(actual_node)
            details = [f"实际节点 {actual_node} 是演练输入中的原有节点，按规则视为 0s Ready"]
            if rec is not None and rec.ready_at != 0:
                details.append(
                    f"注意：节点日志把 {actual_node} 的 Ready 时刻记为 {rec.ready_at}s，"
                    "与“原有节点 0s Ready”规则不一致，对账以规则为准")
            return _NodeCheck(
                status="existing_node_zero", ready_at=0,
                satisfied=0 <= bound_at, details=details,
            )
        if not node_complete:
            return _NodeCheck(
                status="node_log_incomplete", pending=True,
                details=[
                    f"实际新节点 {actual_node} 的核对依赖节点 Ready 日志，但节点日志仅确认"
                    f"收齐到 {acct.node_cutoff}s，未到核对时点 {checked_at}s，标为待核验",
                ],
            )
        rec = acct.node_records.get(actual_node)
        if rec is None:
            return _NodeCheck(
                status="no_ready_record", satisfied=False,
                details=[f"节点日志已收齐到核对时点 {checked_at}s，但没有实际节点 "
                         f"{actual_node} 的首次 Ready 记录"],
            )
        if rec.ready_at <= bound_at:
            return _NodeCheck(
                status="ready_before_binding", ready_at=rec.ready_at, satisfied=True,
                details=[f"节点日志记录 {actual_node} 于 {rec.ready_at}s 首次 Ready，"
                         f"早于/等于绑定时刻 {bound_at}s"],
            )
        return _NodeCheck(
            status="ready_after_binding", ready_at=rec.ready_at, satisfied=False,
            details=[f"节点日志记录 {actual_node} 直到 {rec.ready_at}s 才首次 Ready，"
                     f"晚于绑定时刻 {bound_at}s"],
        )

    def _check_planned_node_by_deadline(
        self, *, acct: _Account, planned_node: str, deadline: int,
        checked_at: int, node_complete: bool, original_nodes: Dict[str, Any],
    ) -> _NodeCheck:
        """时限内未绑分支：计划节点到 deadline 是否已经 Ready。"""
        if planned_node in original_nodes:
            return _NodeCheck(
                status="existing_node_zero", ready_at=0, satisfied=True,
                details=[f"计划节点 {planned_node} 是原有节点，按规则 0s 即 Ready，"
                         f"到时限 {deadline}s 必然已就绪"],
            )
        if not node_complete:
            return _NodeCheck(
                status="node_log_incomplete", pending=True,
                details=[
                    f"计划新节点 {planned_node} 的就绪情况依赖节点 Ready 日志，但节点日志"
                    f"仅确认收齐到 {acct.node_cutoff}s，未到核对时点 {checked_at}s，标为待核验",
                ],
            )
        rec = acct.node_records.get(planned_node)
        if rec is None:
            return _NodeCheck(
                status="no_ready_record", satisfied=False,
                details=[f"节点日志已收齐到核对时点 {checked_at}s，但没有计划节点 "
                         f"{planned_node} 的首次 Ready 记录"],
            )
        if rec.ready_at <= deadline:
            return _NodeCheck(
                status="ready_by_deadline", ready_at=rec.ready_at, satisfied=True,
                details=[f"节点日志记录计划节点 {planned_node} 于 {rec.ready_at}s Ready，"
                         f"不晚于时限 {deadline}s"],
            )
        return _NodeCheck(
            status="ready_after_deadline", ready_at=rec.ready_at, satisfied=False,
            details=[f"节点日志记录计划节点 {planned_node} 于 {rec.ready_at}s 才 Ready，"
                     f"晚于时限 {deadline}s"],
        )

    # ---- 序列化辅助 --------------------------------------------------------

    def _ledger_out(self, acct: _Account, kind: str) -> LedgerState:
        if kind == _NODE_KIND:
            entries = [
                self._node_entry_out(r)
                for r in sorted(acct.node_records.values(), key=lambda r: (r.ready_at, r.node))
            ]
            batches = [
                BatchOut(batch_id=b.batch_id, seq=b.seq,
                         collected_until_seconds=b.collected_until,
                         entry_count=b.entry_count)
                for b in acct.node_batches
            ]
            return LedgerState(kind=_NODE_KIND, collected_until_seconds=acct.node_cutoff,
                               entry_count=len(entries), entries=entries, batches=batches)
        entries = [
            self._binding_entry_out(r)
            for r in sorted(acct.binding_records.values(), key=lambda r: (r.bound_at, r.pod))
        ]
        batches = [
            BatchOut(batch_id=b.batch_id, seq=b.seq,
                     collected_until_seconds=b.collected_until,
                     entry_count=b.entry_count)
            for b in acct.binding_batches
        ]
        return LedgerState(kind=_BINDING_KIND, collected_until_seconds=acct.binding_cutoff,
                           entry_count=len(entries), entries=entries, batches=batches)

    @staticmethod
    def _node_entry_out(r: _NodeRecord) -> LogEntryOut:
        return LogEntryOut(key=r.node, at_seconds=r.ready_at, node=r.node,
                           zone=r.zone, batch_id=r.batch_id)

    @staticmethod
    def _binding_entry_out(r: _BindingRecord) -> LogEntryOut:
        return LogEntryOut(key=r.pod, at_seconds=r.bound_at, pod=r.pod,
                           target_node=r.node, node=r.node, zone=r.zone,
                           batch_id=r.batch_id)

    @staticmethod
    def _entry_dict(kind: str, e: Any) -> Dict[str, Any]:
        if kind == _NODE_KIND:
            return {"node": e.node, "ready_at_seconds": e.ready_at_seconds, "zone": e.zone}
        return {"pod": e.pod, "node": e.node,
                "bound_at_seconds": e.bound_at_seconds, "zone": e.zone}

    @staticmethod
    def _record_dict(kind: str, old: Any) -> Dict[str, Any]:
        if kind == _NODE_KIND:
            return {"node": old.node, "ready_at_seconds": old.ready_at, "zone": old.zone}
        return {"pod": old.pod, "node": old.node,
                "bound_at_seconds": old.bound_at, "zone": old.zone}

    @staticmethod
    def _record_matches(kind: str, old: Any, e: Any) -> bool:
        if kind == _NODE_KIND:
            return old.node == e.node and old.ready_at == e.ready_at_seconds and old.zone == e.zone
        return (old.pod == e.pod and old.node == e.node
                and old.bound_at == e.bound_at_seconds and old.zone == e.zone)


def _kind_prefix(kind: str) -> str:
    return "node" if kind == _NODE_KIND else "binding"


# 全局单例：单进程 uvicorn / docker compose 单容器内共享台账
store = ReconcileStore()

"""FastAPI 入口：跨区监控采集器 Pending Pod 扩容演练 + 扩容后落点/时限对账。"""
from typing import List, Optional

from fastapi import FastAPI, Query

from .models import (
    AccountSummary,
    BindingLogBatchRequest,
    BatchUploadResponse,
    NodeLogBatchRequest,
    ReconciliationAccount,
    ReconciliationReport,
    SimulateRequest,
    SimulateResponse,
)
from .reconcile import store
from .scheduler import simulate

app = FastAPI(
    title="collector-reschedule-drill",
    version="0.2.0",
    description=(
        "跨区监控采集器 Pending Pod 扩容演练：模拟拓扑分布约束下的节点池扩容与绑定；"
        "并提供 /reconciliations 对账 API：按 /simulate 可行方案建账，分批录入节点 "
        "Ready 日志与 Pod 首次绑定日志，逐 Pod 核对计划/实际落点与绑定时限。"
    ),
)


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/simulate", response_model=SimulateResponse)
def post_simulate(req: SimulateRequest) -> SimulateResponse:
    return simulate(req)


# ---------------------------------------------------------------------------
# 对账 API
# ---------------------------------------------------------------------------

@app.post(
    "/reconciliations",
    response_model=ReconciliationAccount,
    status_code=201,
    summary="提交原扩容参数，按 /simulate 可行方案与绑定时限建账",
)
def create_reconciliation(req: SimulateRequest) -> ReconciliationAccount:
    acct = store.create_account(req)
    return store.account_out(acct)


@app.get(
    "/reconciliations",
    response_model=List[AccountSummary],
    summary="列出全部对账台账及两份日志的收齐时刻",
)
def list_reconciliations() -> List[AccountSummary]:
    return store.list_summaries()


@app.get(
    "/reconciliations/{reconciliation_id}",
    response_model=ReconciliationAccount,
    summary="查看台账：建账参数快照、计划落点、两份日志当前状态",
)
def get_reconciliation(reconciliation_id: str) -> ReconciliationAccount:
    return store.account_out(store.get_account(reconciliation_id))


@app.post(
    "/reconciliations/{reconciliation_id}/node-logs",
    response_model=BatchUploadResponse,
    summary="分批录入节点首次 Ready 日志（可含计划外节点）",
)
def upload_node_logs(
    reconciliation_id: str, batch: NodeLogBatchRequest
) -> BatchUploadResponse:
    return store.upload_node_batch(reconciliation_id, batch)


@app.post(
    "/reconciliations/{reconciliation_id}/binding-logs",
    response_model=BatchUploadResponse,
    summary="分批录入 Pod 首次绑定日志（含实际节点）",
)
def upload_binding_logs(
    reconciliation_id: str, batch: BindingLogBatchRequest
) -> BatchUploadResponse:
    return store.upload_binding_batch(reconciliation_id, batch)


@app.get(
    "/reconciliations/{reconciliation_id}/report",
    response_model=ReconciliationReport,
    summary="按 Pod 输出计划落点、实际落点与对账结果（可指定核对时点）",
)
def get_reconciliation_report(
    reconciliation_id: str,
    checked_at_seconds: Optional[int] = Query(
        default=None, ge=0,
        description="核对时点（演练相对秒数）；节点日志须收齐到该时刻。缺省取绑定时限",
    ),
) -> ReconciliationReport:
    return store.build_report(reconciliation_id, checked_at_seconds)

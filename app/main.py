"""FastAPI 入口：跨区监控采集器 Pending Pod 扩容演练。"""
from fastapi import FastAPI

from .models import SimulateRequest, SimulateResponse
from .scheduler import simulate

app = FastAPI(
    title="collector-reschedule-drill",
    version="0.1.0",
    description="跨区监控采集器 Pending Pod 扩容演练：模拟拓扑分布约束下的节点池扩容与绑定",
)


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/simulate", response_model=SimulateResponse)
def post_simulate(req: SimulateRequest) -> SimulateResponse:
    return simulate(req)

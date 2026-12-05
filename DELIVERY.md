# 交付说明：扩容后采集 Pod 落点与绑定时限对账 API

本次交付在保留原 `/simulate` 演练服务的基础上，新增一套**对账（reconciliation）API**：
提交原扩容参数 → 按 `/simulate` 的可行方案与绑定时限建账 → 分批录入两份日志 →
逐 Pod 核对计划落点 / 实际落点 / 对账结果。

## 一、改动文件

| 文件 | 说明 |
| --- | --- |
| `app/models.py` | 新增对账相关 Pydantic 模型（批次请求、台账、计划账户、逐 Pod 行、报告与汇总）；原有模型与 `/simulate` 契约未改 |
| `app/reconcile.py` | **新增**对账引擎：内存台账仓库、批次受理（先校验后提交）、收齐高水位推进、已确认时段重传保护、逐 Pod 判定 |
| `app/main.py` | 新增 6 个 `/reconciliations...` 路由；`POST /simulate` 与 `/healthz` 原样保留；版本号 0.1.0 → 0.2.0 |
| `tests/test_reconcile.py` | **新增** 19 个对账测试（`tests/test_simulate.py` 原 8 个测试未改） |
| `scripts/reconcile_demo.sh` | **新增** 一键端到端试跑脚本（建账→分批录入→中期/最终报告→退回→重放） |
| `scripts/format_report.py`、`scripts/show_account.py` | **新增** demo 用的 JSON 可读化格式化器（仅标准库） |
| `README.md` | 新增「扩容后对账 API」完整章节：规则、端点表、10 步可复制 curl、漂移/异常试跑说明；更新测试章节 |
| `.gitignore` | 新增（忽略 `__pycache__`、`.pytest_cache`、venv 等） |
| `Dockerfile`、`docker-compose.yml`、`requirements.txt`、`app/scheduler.py`、`app/__init__.py` | **未改动**；新模块位于 `app/` 内，镜像构建时随 `COPY app ./app` 进入，无新增依赖 |

## 二、已实现内容（对照需求）

1. **建账复用可行方案**：`POST /reconciliations` 接收与 `/simulate` 完全相同的
   `SimulateRequest`，内部调用同一个 `scheduler.simulate()`。可行时建账，计划 Pod 的
   计划落点/计划绑定时刻取自 `simulate.bindings`，计划新节点 Ready 时刻取自
   `scale_actions`；请求中的原有 `nodes[]` 一律记为 **0s Ready** 的系统事实。
   方案无解时仍返回 201 台账但 `plan_feasible=false/reconcilable=false`，
   日志录入与报告返回 `409 PLAN_NOT_FEASIBLE` 并带 `blockers`。
2. **两份日志分开录入、可分批补录**：
   - `POST /reconciliations/{id}/node-logs`：节点首次 Ready 日志（`node` +
     `ready_at_seconds` + 可选 `zone`），**允许计划外节点**；
   - `POST /reconciliations/{id}/binding-logs`：Pod 首次绑定日志（`pod` + 实际
     `node` + `bound_at_seconds` + 可选 `zone`）。
   时间均为从演练开始的秒数；台账按键合并（节点以 node、绑定以 pod 为键），
   保留每个受理批次的 batch_id / 序号 / 收齐时刻 / 条数。
3. **收齐时刻各自向前推进**：每份台账维护 `collected_until_seconds` 高水位，
   每批携带本批确认的收齐时刻；回退到更早时刻返回 `409 COLLECTED_UNTIL_REGRESSED`，
   状态不变。
4. **已确认时段原样重传保护**：事件时刻 `at <= 当前收齐高水位` 视为已确认时段。
   批次中出现台账没有的键（新增）或同键字段不一致（改动）时，**整批退回**
   `409 BATCH_CONTENT_CONFLICT`，错误体含逐条 `conflicts`（类型、键、既有/ incoming）；
   所有校验在提交前完成，混合批次中本可受理的未确认记录也不会落账（原子性）。
   退回只写内部审计计数，**记录、收齐时刻、结论均不变**。相同 `batch_id` + 相同
   内容的重发按幂等重放返回 `replay=true` 且不新增批次；同 id 不同内容返回
   `409 BATCH_ID_CONFLICT`。
5. **逐 Pod 对账报告** `GET /reconciliations/{id}/report?checked_at_seconds=`
   （缺省核对时点 = 绑定时限），每行含计划区/计划节点/计划时刻、实际绑定、
   实际节点 Ready 时刻与核查状态、`placement_match`、结论码与中文明细：
   - 按时绑定（实际绑定 ≤ 时限）：查**实际节点**在绑定时刻是否已有 Ready 记录。
     原有节点按 0s 规则直接成立；新节点要求节点日志收齐到**核对时点**，
     否则 `PENDING_VERIFICATION`；Ready 晚于绑定或完整日志中无记录判
     `ACTUAL_NODE_NOT_READY_AT_BINDING`；节点相同为 `MATCH_ON_TIME`，
     不同为 `DRIFT_ON_TIME`（计划外节点会在明细中标注）。
   - 时限内未绑（无 ≤ 时限记录，或仅有超时迟绑记录）：绑定日志未收齐到**时限**
     一律 `PENDING_VERIFICATION`；收齐后查**计划节点**到时限是否 Ready
     （原有节点按 0s）：已 Ready 而未绑 → `PLANNED_NODE_READY_BUT_POD_UNBOUND`；
     日志显示晚于时限 Ready 或无记录 → `PLANNED_NODE_NOT_READY_BY_DEADLINE`。
   - 报告顶部给出两个收齐闸门布尔值；`summary` 统计一致/漂移/异常/待核验与
     `all_conclusive`；计划外节点、计划外 Pod 分别在
     `unplanned_node_records` / `unplanned_pod_bindings` 单列。
6. **保留原服务与部署方式**：`/simulate` 代码与行为未动，原 8 个测试全部仍通过；
   仍是 FastAPI + uvicorn，`docker compose up --build` 方式不变；新增接口自动出现在
   `/docs`（OpenAPI 已核对共 7 个路径）。
7. **可试跑材料**：README 新增章节给出与场景 1 同参数的 10 步完整 curl
   （建账捕获 `RID`、两批节点日志、两批绑定日志、中期/最终报告、409 退回、
   原样重放）及漂移/异常改法；`scripts/reconcile_demo.sh` 可一键跑完整主流程并
   打印逐 Pod 核对表。

## 三、实测记录（本环境实际执行）

环境：Linux + Python 3.11.2（系统无 pip/venv，已引导 pip 并以 `--user` 安装
`requirements.txt` 锁定的 fastapi==0.165.1 / uvicorn==0.55.0（解析到 pydantic 2.14.4）
及 pytest、httpx、pyflakes、pyyaml）。**本环境没有 docker / docker compose 运行时**
（`which docker` 无结果，无 daemon、无 sudo）。

1. **自动化测试**：`python3 -m pytest tests/ -q` →
   **27 passed**（原 `test_simulate.py` 8 个 + 新增 `test_reconcile.py` 19 个）。
   新测试覆盖：建账计划精确断言、列表/详情/404、422 复用校验、分批推进全一致、
   两类待核验闸门与补录后转一致、核对时点闸门对原有节点豁免、新增/改动/混合批次
   整批退回与状态不变、收齐时刻回退拒绝、batch_id 幂等与复用冲突、计划外节点漂移、
   实际节点绑定后才 Ready / 无 Ready 记录、计划节点已 Ready 却未绑、迟绑走未绑分支、
   计划新节点实际超时 Ready、计划外 Pod 单列、无解方案拒绝录入与报告。
2. **静态检查**：`python3 -m pyflakes app/ scripts/ tests/` 无告警；
   `python3 -m compileall app scripts` 通过。
3. **真实 HTTP 端到端**：以 `python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000`
   启动服务后：
   - `bash scripts/reconcile_demo.sh http://127.0.0.1:8000` 退出码 0。关键实测输出：
     中期报告（节点收齐 300、绑定仅收齐 60）为
     `collector-1 MATCH_ON_TIME`、`collector-2/3 PENDING_VERIFICATION`
     （汇总 一致=1 待核验=2）；补录绑定到 300 后最终报告
     `一致=3 全部定论=True`，计划外节点 `spare-c@150s` 单列；
     塞入已确认时段新增 `ghost-node@50s` 返回 `HTTP 409 BATCH_CONTENT_CONFLICT /
     NEW_RECORD_IN_CONFIRMED_WINDOW`；退回后台账仍为 cutoff=300、3 条记录、2 批次；
     原 `batch_id=node-batch-1` 原样重传返回 `replay=true` 且批次仍为 2 个。
   - 额外 HTTP 断言脚本（漂移到 `spare-bx@30s`、`rogue@200s` 晚于 `collector-1@100s`
     绑定、`collector-3` 漏录、核对时点 300/200 闸门、404、无解台账 409）全部通过
     （`ALL LIVE CHECKS PASSED`）。
   - 按 README 中**逐字的内联 curl 序列**编写的走查脚本执行到
     `README WALKTHROUGH ALL ASSERTIONS PASSED`（含每步状态码与报告断言）。
   - `GET /openapi.json` 确认路径：`/healthz`、`/simulate`、`/reconciliations`(GET/POST)、
     `/reconciliations/{id}`(GET)、`.../node-logs`(POST)、`.../binding-logs`(POST)、
     `.../report`(GET)。
4. **Compose 配置**：`docker-compose.yml` 经 PyYAML 解析合法（服务 `drill`、
   `build: .`、`8000:8000`、healthcheck 指向 `/healthz`）；Dockerfile 结构未变。

## 四、未完成 / 限制（如实说明）

1. **未实际执行 `docker compose up --build`**：当前沙箱没有 Docker CLI / 守护进程，
   也无 sudo 安装。镜像路径未做真机构建验证；但 Dockerfile 仅 `COPY requirements.txt`
   + `pip install` + `COPY app ./app`，新模块随 `app/` 一起打包、无新依赖，
   容器 CMD 即本次本地实测使用的 uvicorn 命令。请在有 Docker 的环境按 README 首行
   复验：`docker compose up --build` 后 `bash scripts/reconcile_demo.sh`。
2. **台账为进程内存存储**：重启即清空，且仅适用于单进程（compose 默认单 uvicorn
   worker、单容器，满足当前部署）。若未来多副本/多 worker 或需要审计留存，需把
   台账与批次改为数据库持久化（引擎已按仓库方法隔离，替换 `ReconcileStore` 即可）。
3. **收齐时刻是值班员的完整性声明**：服务能强制批次内容与"已确认时段只接受原样重传"
   的一致性，但无法从原始日志文件本身判断声明之外是否真的无遗漏；待核验机制正是为
   这种"声明未到时点"设计的。
4. **未做鉴权、多用户、分页与 K8s 真实事件接入**：需求未要求；日志按设计由值班员
   通过 API 录入。
5. **未创建 git 提交**：用户未要求提交。仓库初始快照本身带有特殊索引状态
   （基线文件为 staged deletion，工作树为归档解包后的未跟踪文件），本次改动均在
   工作树中；如需提交，建议先确认 `git add` 范围再由操作者执行。

## 五、复核命令速查

```bash
# 测试（需 pip install -r requirements.txt pytest httpx）
python3 -m pytest tests/ -q

# 本地启动
python3 -m uvicorn app.main:app --port 8000

# 或 Docker
docker compose up --build

# 一键对账试跑（服务在 8000 时）
bash scripts/reconcile_demo.sh http://localhost:8000
```

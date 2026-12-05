# LoRaWAN Class A 本地下行时序演练（FastAPI + Docker Compose）

电池抄表终端上报后只短暂开窗等确认。本项目用一个**虚拟整数秒时钟**把 LoRaWAN
Class A 的 RX1/RX2 下行时序搬到本地，在 FastAPI 的 `/docs` 里逐秒推进、按
「表号 / 帧号 / 上行结束秒 / 网关」提交转报，并裁决确认指令该在哪一窗、由哪台
网关发出。两台网关各有一个**独立的本地 UDP 接收端进程**模拟，逐条记录实收的
确认指令（JSONL），可按帧查窗口、网关资格与未确认原因。

## 拓扑

```
                    ┌──────────────────────────────────────────────┐
                    │            FastAPI 演练服务器 (:8000)          │
  /docs 逐秒操作 ───▶│  时钟/帧状态机 · 窗口裁决 · 网关资格 · UDP 发送 │
                    └───────┬───────────────────────────┬──────────┘
            UDP JSON 确认指令│                           │ UDP JSON 确认指令
                            ▼                           ▼
                 ┌─────────────────────┐     ┌─────────────────────┐
                 │ gw1  UDP 接收端      │     │ gw2  UDP 接收端      │
                 │ 17001 → gw1_*.jsonl │     │ 17002 → gw2_*.jsonl │
                 │ （模拟 1 号网关）    │     │ （模拟 2 号网关）    │
                 └─────────────────────┘     └─────────────────────┘
  预置表：M1 1号水表（北区）、M2 2号水表（南区）
  预置网关：GW1 → UDP 17001；GW2 → UDP 17002（compose 内主机名 gw1/gw2）
```

## 时序规则（实现口径）

- 虚拟时钟从 `0` 开始，`POST /sim/tick` 每次 **+1 秒**，并触发到点窗口裁决。
- 帧 `(meter_id, frame_no)` 的上行结束秒为 `t0`：
  - **RX1 第一窗 = `t0 + 1` 秒**：可 `POST /frames/{m}/{f}/send` 手动发，
    也可 `POST .../wait` 显式等，或什么都不做直接推进（等价于等）。
  - **RX2 第二窗 = `t0 + 2` 秒**：tick 到该秒时**自动裁决**——有合格网关就发，
    没有就把帧记为 `unacknowledged` 并给出原因；错过两窗即未确认。
- 网关在某秒 `T` 合格，当且仅当：
  1. 该网关已转报过本帧（同一网关重复转报只算一个候选）；
  2. `T >= earliest_second`（`PUT /gateways/{id}/config` 设的“从第几秒可发”）；
  3. `T >= last_send_at + cooldown_seconds`（发完冷却 `cooldown_seconds` 秒后恢复；
     例如第 1 秒发、冷却 2 秒，则第 3 秒恢复，第 2 秒仍被挡）。
- **冷却按网关全局生效**：GW1 给 M1 发过后，M2 的帧在冷却期内也不能再用 GW1。
- 自动选网关规则：合格网关中按 `gateway_id` 字典序取第一个（确定性，便于复现）；
  也可在 `/send` 请求体里显式指定 `gateway_id`（不合格会返回 409 及明细）。
- 同一 `(meter_id, frame_no)` **最多发一条确认**；重复发送返回 `409 FRAME_ALREADY_ACKED`。
- 帧终结（acked / unacknowledged）之后才到达的转报一律标 `late=true, usable=false`
  留痕，**不会重新打开窗口**；当前秒已越过 RX2 边界的转报同样判迟到。
- 未确认原因码：`NO_RELAY`（无任何转报）、`LATE_RELAY_ONLY`（转报全迟到）、
  `NO_ELIGIBLE_GATEWAY`（有转报但起发秒/冷却不满足，附带每个被挡网关的明细）。

## 用 Docker Compose 启动（交付方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

三个服务：

| 服务 | 角色 | 端口 / 说明 |
| --- | --- | --- |
| `server` | FastAPI + uvicorn，演练裁决与 UDP 下发 | 宿主机 `8000 → 容器 8000`，带 `/healthz` 健康检查 |
| `gw1` | UDP 网关接收端模拟器（GW1） | 容器内 UDP `17001`，实收写入共享卷 `/data/gw1_received.jsonl` |
| `gw2` | UDP 网关接收端模拟器（GW2） | 容器内 UDP `17002`，实收写入共享卷 `/data/gw2_received.jsonl` |

宿主机可直接看 `./data/gw1_received.jsonl`、`./data/gw2_received.jsonl`
（每行一条实收记录，含接收时间、来源、解析出的确认指令）。

在容器内跑两个规定实测场景（驱动只用标准库）：

```bash
docker compose exec server python scripts/drill_demo.py all \
  --base http://127.0.0.1:8000 --data-dir /data --report /data/drill-result.json
```

> 若宿主机没有 Docker，可用下面的本机等价拓扑，行为与 Compose 完全一致
> （同样的三个进程、同样的端口与 JSONL 布局，只是 UDP 目标用 `127.0.0.1`）。

## 本机直跑（无 Docker）

需要 Python 3.11+：

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt   # 测试另需 requirements-dev.txt
bash scripts/run_local.sh                            # 启动两个 UDP 接收端 + uvicorn
# 另开一个终端：
.venv/bin/python scripts/drill_demo.py all
```

`run_local.sh` 会清空旧的 `data/gw{1,2}_received.jsonl` 并在退出时清理子进程。
也可以手动分别启动：

```bash
.venv/bin/python sim/gateway_udp_sim.py --id GW1 --port 17001 --log data/gw1_received.jsonl &
.venv/bin/python sim/gateway_udp_sim.py --id GW2 --port 17002 --log data/gw2_received.jsonl &
RECEIPT_LOG_DIR=data .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 在 /docs 里手动演练（建议路径）

1. `PUT /gateways/GW1/config`，body：`{"earliest_second": 0, "cooldown_seconds": 2}`；
   对 GW2 设 `{"earliest_second": 2, "cooldown_seconds": 0}`。
2. `POST /frames` 登记：`{"meter_id":"M1","frame_no":201,"uplink_end":0}`
   （RX1=第 1 秒，RX2=第 2 秒）。
3. `POST /relays` 提交转报，四要素：
   `{"meter_id":"M1","frame_no":201,"uplink_end":0,"gateway_id":"GW1"}`，
   同一帧可再用 `gateway_id:"GW2"` 提交一次（验证两网关转报同一帧）。
4. `POST /sim/tick` → 时钟 1，RX1 开窗：
   - 发：`POST /frames/M1/201/send`，body `{}`（自动选网关）或
     `{"gateway_id":"GW1"}`（指定）；
   - 等：`POST /frames/M1/201/wait`，body `{"window":1}`。
5. 再 `POST /sim/tick` → 时钟 2，RX2 自动裁决（有合格网关即发，否则记未确认）。
6. 查询：
   - `GET /frames/M1/201`：窗口轨迹、全部转报、各网关当前资格、下发记录/未确认原因、帧事件；
   - `GET /frames/M1/201/unacked-reason`：只看未确认原因；
   - `GET /unacknowledged`：全部未确认帧；
   - `GET /gateways/GW1/receipts` / `GET /gateways/GW2/receipts`：UDP 接收端实收；
   - `GET /sim/state`：时钟、表、网关、帧、事件全量快照。
7. `POST /sim/reset` 重来（默认连网关起发/冷却配置一起恢复预置值；
   带 `?keep_gateway_config=true` 只清帧与运行态）。

## 两个规定实测场景（`scripts/drill_demo.py`）

| 子命令 | 覆盖要求 | 关键断言 |
| --- | --- | --- |
| `duplicate` | **两网关转报同一帧** | M1#101 同时被 GW1/GW2 转报；RX1 自动选 GW1 发 1 条；重复发送 409；两个 UDP 接收端按 `ack_id` 核对：仅 GW1 实收 1 条，GW2 零条 |
| `contention` | **两表争用网关** | M1#201、M2#202 同 t0=0；M1 在 RX1 经 GW1 发出（GW1 冷却=2）；M2 RX1 等待，第 1 秒补 GW2 转报（GW2 第 2 秒起可发）；第 2 秒 RX2 时 GW1 冷却到第 3 秒仍被挡，M2 自动改由 GW2 发出；GW1 接收端无 M2 指令 |
| `miss` | 错过两窗 + 迟到转报 + 原因查询 | M1#301 仅由第 5 秒才起发的 GW2 转报 → `NO_ELIGIBLE_GATEWAY`（明细 NOT_STARTED）；M2#302 无转报 → `NO_RELAY`；第 2 秒终结后补 GW1 转报判迟到、不开窗；未来帧 t0=10 的窗口锚定在 11/12 |

最近一次实跑结果：**42/42 项断言通过**（15 + 14 + 13），详见
[`docs/VERIFICATION.md`](docs/VERIFICATION.md) 与 [`docs/drill-transcript.txt`](docs/drill-transcript.txt)。

## API 一览（OpenAPI 共 18 个路径）

| 方法与路径 | 作用 |
| --- | --- |
| `GET /` | 中文操作引导页 |
| `GET /healthz` | 健康检查（含当前时钟） |
| `POST /sim/reset` | 重置演练 |
| `POST /sim/tick` | 虚拟秒 +1 并裁决到点窗口，返回本秒事件 |
| `GET /clock` / `GET /sim/state` | 当前秒 / 全量快照 |
| `GET /meters` | 预置 M1、M2 |
| `GET /gateways` | 两台网关配置 + 当前资格/冷却 |
| `PUT /gateways/{id}/config` | 设置 `earliest_second`、`cooldown_seconds` |
| `GET /gateways/{id}/receipts` | 读 UDP 接收端 JSONL 实收记录 |
| `POST /frames` | 登记上行帧（表号/帧号/上行结束秒） |
| `GET /frames?status=` | 帧列表过滤 |
| `POST /relays` | 提交转报（表号/帧号/上行结束秒/网关） |
| `GET /frames/{m}/{f}` | 帧详情：窗口、转报、网关资格、结果、事件 |
| `GET /frames/{m}/{f}/unacked-reason` | 按帧查未确认原因 |
| `POST /frames/{m}/{f}/send` | 开窗秒发确认（可指定 window/gateway） |
| `POST /frames/{m}/{f}/wait` | RX1 显式等待 |
| `GET /unacknowledged` | 未确认帧汇总 |
| `GET /downlinks` | 引擎已发确认指令清单 |

业务错误统一信封：`{"error": {"code": "...", "message": "...", "details": {...}}}`，
HTTP 状态为 404（未知表/网关/帧）、409（状态/窗口/资格冲突）或 422（参数校验）。

## UDP 确认指令格式

引擎发出的每个数据报是一行 UTF-8 JSON（`kind=downlink_ack_command`），主要字段：

```json
{
  "protocol": "class-a-ack-drill/1",
  "kind": "downlink_ack_command",
  "ack_id": "ACK-M2-202-0002",
  "meter_id": "M2", "frame_no": 202, "uplink_end": 0,
  "window": 2, "window_name": "RX2", "window_second": 2,
  "virtual_send_second": 2,
  "gateway_id": "GW2", "decision": "auto_rx2",
  "issued_wall_ts": 1796441832.12
}
```

接收端落盘记录额外包含 `seq / recv_iso / from{ip,port} / bytes / command`。
UDP 本身不保证送达；本演练在本机/compose 网络内用接收端 JSONL 作为“实收”地面真值，
并由驱动按 `ack_id` 交叉核对引擎发送记录与接收端记录。

## 测试

```bash
.venv/bin/python -m pytest tests/ -v
```

14 个测试覆盖：RX1 手动发送与一次限制、RX2 自动 + 冷却跨表切换、两类未确认原因、
起发秒拦截明细、迟到转报不开窗、窗口按 t0 锚定、未知资源/时间不一致、
**真实 UDP 回环收包**、重置语义，以及 FastAPI TestClient 的 `/docs`、OpenAPI、
错误信封、HTTP 全流程和实收日志读取。

## 实现说明与取舍

- 纯 Python 标准库 + FastAPI/Pydantic；状态为进程内内存态，加锁保证线程安全，
  适合单实例本地演练；`POST /sim/reset` 可随时重来。
- 时钟是**离散虚拟秒**而非真实墙钟定时器：这样在 `/docs` 里可以精确、可复现地
  逐秒演练，测试与场景脚本不依赖真实等待。UDP 发送使用真实 socket，两个接收端
  是真实独立进程/容器，因此“实收”链路是真的。
- 网关选择采用确定性字典序，避免随机选择导致实测不可复现；显式指定网关仍保留。
- 转报走 HTTP 提交（题目要求在 `/docs` 按四要素提交）；UDP 方向只用于下行确认落地。

## 待补项（TODO）

1. **Compose 实机运行**：当前构建/编排文件已通过 YAML 与 OpenAPI 校验，本机沙箱
   无 Docker 引擎/CLI，未能在此环境执行 `docker compose up --build`；已用完全相同的
   进程拓扑（两 UDP 接收端 + uvicorn、相同端口与 JSONL 约定）完成实测。目标环境
   执行一次 `docker compose up --build` 与容器内 `drill_demo.py all` 即可闭环。
2. 转报目前是 HTTP 手工提交；后续可让网关模拟器按 Semtech UDP  packet-forwarder
   协议（PUSH_DATA）把上行转报也经 UDP 送进服务器，实现双向 UDP。
3. 状态仅在内存；可加 SQLite/JSON 持久化与演练历史回放。
4. 网关选择目前是固定字典序；可引入 RSSI/SNR、负载、优先级或随机策略，并在
   `/gateways` 暴露选择策略配置。
5. `/docs` 的 Swagger UI 默认走 CDN 资源；离线环境可改用本地托管的 swagger-ui 静态资源。
6. 可加一个简单的实时看板（时钟/窗口/事件流）与 WebSocket 事件推送，替代纯 /docs 操作。

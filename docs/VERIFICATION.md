# 交付核对与实测报告

- 日期：2026-12-05
- 工作区：`/workspace`（git 仓库，基线提交 `294fbe3 initial: platform archive`，开始时工作区干净）
- 结论：**14/14 自动化测试通过；三个端到端场景 42/42 项断言通过；两个规定场景
  （两网关转报同一帧、两表争用网关）均已实跑并由两个 UDP 接收端落盘记录交叉核对。**

## 1. 环境与验证方式

| 项 | 实际情况 |
| --- | --- |
| OS | Linux 7.0.0-44-generic（容器沙箱），用户 `node`（uid 1000，无 sudo） |
| Python | 系统 Python 3.11.2；在 `/workspace/.venv` 新建虚拟环境（`ensurepip` 缺失，用官方 get-pip 引导） |
| 依赖 | `fastapi==0.115.6`、`uvicorn[standard]==0.34.0`、`pydantic==2.10.4`（与 `requirements.txt` 锁定一致）；测试另装 `pytest==8.3.4`、`httpx==0.28.1`、`PyYAML==6.0.2` |
| Docker | **沙箱内无 `docker`/`docker compose`/`dockerd`/`containerd`，也无 `/var/run/docker.sock`**，因此无法在此容器内真正执行 `docker compose up --build`。已用 PyYAML 校验 `docker-compose.yml` 结构，并按 Compose 的**完全相同进程拓扑**在本机实跑（见下） |

本机实测拓扑（与 Compose 三服务一一对应，仅 UDP 主机名换成回环地址；
最终复跑为全新进程，命令如下）：

```
.venv/bin/python sim/gateway_udp_sim.py --id GW1 --host 127.0.0.1 --port 17001 --log data/gw1_received.jsonl
.venv/bin/python sim/gateway_udp_sim.py --id GW2 --host 127.0.0.1 --port 17002 --log data/gw2_received.jsonl
RECEIPT_LOG_DIR=data GW1_UDP_HOST=127.0.0.1 GW1_UDP_PORT=17001 \
GW2_UDP_HOST=127.0.0.1 GW2_UDP_PORT=17002 \
  .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

在线核对：`GET http://127.0.0.1:8000/healthz` →
`{"status":"ok","service":"class-a-downlink-drill","clock":0}`；
`GET /docs` → HTTP 200（Swagger UI）；`/openapi.json` 正常生成，18 个路径。
`docker-compose.yml` 经 PyYAML 解析，服务为 `server / gw1 / gw2`，
gw 命令、端口、`./data:/data` 卷与 `RECEIPT_LOG_DIR=/data` 均符合预期；
`scripts/run_local.sh` 通过 `bash -n` 语法检查；`python -m compileall app sim scripts` 通过。

## 2. 自动化测试

命令：`.venv/bin/python -m pytest tests/ -v`（完整输出见 `docs/pytest-output.txt`）

```
tests/test_api.py::test_docs_and_openapi_available              PASSED
tests/test_api.py::test_http_duplicate_relay_and_once_only      PASSED
tests/test_api.py::test_receipts_endpoint_reads_udp_sim_jsonl   PASSED
tests/test_api.py::test_rx2_auto_miss_reason_via_http           PASSED
tests/test_engine.py::test_rx1_manual_send_picks_first_eligible_and_is_once_only PASSED
tests/test_engine.py::test_second_window_auto_send_after_wait_and_cooldown_cross_meter PASSED
tests/test_engine.py::test_miss_both_windows_no_relay_records_reason           PASSED
tests/test_engine.py::test_blocked_by_earliest_second_reason_detail            PASSED
tests/test_engine.py::test_late_relay_after_terminal_does_not_reopen_window    PASSED
tests/test_engine.py::test_window_anchored_to_uplink_end_not_clock             PASSED
tests/test_engine.py::test_unknown_meter_and_gateway_rejected                  PASSED
tests/test_engine.py::test_uplink_end_mismatch_rejected                       PASSED
tests/test_engine.py::test_real_udp_sender_loopback_delivers_command           PASSED
tests/test_engine.py::test_reset_restores_seed_config_and_clears               PASSED
======================== 14 passed, 1 warning in 0.55s ========================
```

其中 `test_real_udp_sender_loopback_delivers_command` 起真实 UDP socket 作接收端，
验证引擎发出的数据报能被对端收到且 JSON 字段一致；`test_second_window...` 在引擎层
复现了“GW1 冷却跨表挡住 M2 的 RX2、M2 改走 GW2”的争用路径。

## 3. 端到端实测（真实 HTTP + 真实 UDP 进程 + JSONL 地面真值）

命令（清空两个接收端日志后）：

```bash
: > data/gw1_received.jsonl ; : > data/gw2_received.jsonl
.venv/bin/python scripts/drill_demo.py all \
  --base http://127.0.0.1:8000 --data-dir data \
  --report docs/drill-result.json
# 退出码 0；完整逐步记录见 docs/drill-transcript.txt（约 240 行，含每个请求/响应）
```

汇总：

```
场景 duplicate 结果：15/15 检查通过 → OK
场景 contention 结果：14/14 检查通过 → OK
场景 miss      结果：13/13 检查通过 → OK
全部场景通过 ✅   （DRIVER_EXIT=0）
```

### 3.1 规定场景一：两台网关转报同一帧（`duplicate`，15 项全过）

脚本以 `POST /relays` 让 **GW1、GW2 先后转报同一帧 `M1#101`（uplink_end=0）**，
随后 `POST /sim/tick` 到第 1 秒（RX1），`POST /frames/M1/101/send` 空体自动选网关。

实测关键响应（摘自 `docs/drill-transcript.txt`）：

- 帧查询：`relayed_gateway_ids == ["GW1","GW2"]`，两条转报 `usable=true`。
- 发送结果：`ack_id=ACK-M1-101-0001, gateway_id=GW1, window=1(RX1), send_second=1,
  decision=manual_rx1`（两台都合格，确定性字典序选 GW1）。
- 再次发送同一帧：**HTTP 409**
  `error.code=FRAME_ALREADY_ACKED`，消息含原 ack_id 与“同一表同一帧最多发一次”。
- 再 tick 到第 2 秒：事件列表为空（已确认帧不再触发任何下发）。
- UDP 实收交叉核对（按 `ack_id` 在两个 JSONL 中检索）：
  - `ACK-M1-101-0001` 在 **GW1 接收端恰好 1 条**；GW2 接收端无 `M1#101` 任何指令。

### 3.2 规定场景二：两台表争用网关（`contention`，14 项全过）

配置：`GW1 earliest=0, cooldown=2`；`GW2 earliest=2, cooldown=0`。
`M1#201`、`M2#202` 均 `uplink_end=0`（RX1=1、RX2=2）。

时序与实测：

1. 第 0 秒：M1#201 由 GW1+GW2 转报；M2#202 仅由 GW1 转报。
2. tick → 第 1 秒：两帧 RX1 同时开窗（`window_open` ×2）。
3. `POST /frames/M1/201/send`：GW2 因 `NOT_STARTED（第 2 秒起）`被挡，
   **M1#201 在第 1 秒经 GW1 走 RX1 发出** `ACK-M1-201-0001`。
4. `POST /frames/M2/202/wait`：M2 的 RX1 记为 `waited`（第一窗选择等）。
5. 第 1 秒补 `POST /relays` 让 GW2 转报 M2#202：`relay_at=1, usable=true`（窗口内及时转报）。
6. `GET /gateways`（时钟 1）：GW1 `last_send_at=1, cooldown_until=3`；
   GW2 `block_reasons=["NOT_STARTED：…第 2 秒起才可发，当前第 1 秒"]`。
7. tick → 第 2 秒，M2#202 的 RX2 自动裁决，tick 事件原文：

   ```json
   {"seq": 14, "at_second": 2, "kind": "downlink_sent",
    "ack_id": "ACK-M2-202-0002", "meter_id": "M2", "frame_no": 202,
    "gateway_id": "GW2", "window": 2, "send_second": 2, "decision": "auto_rx2",
    "udp_target": "127.0.0.1:17002",
    "blocked_candidates": [{"gateway_id": "GW1",
      "blocks": ["COOLDOWN：GW1 第 1 秒发过确认，冷却 2 秒，第 3 秒才恢复（当前第 2 秒）"]}]}
   ```

   即：**GW1 的冷却跨表约束了 M2**（第 2 秒 `2 < 3` 仍被挡），
   而 GW2 到了起发秒且空闲、且已转报 M2，于是 RX2 自动选 GW2 发出。
8. 帧查询窗口轨迹：M2#202 `RX1=waited`、`RX2=sent/gateway=GW2`；
   第 2 秒网关资格：GW1 `eligible_now=false`（COOLDOWN），GW2 `eligible_now=true`。
9. UDP 实收核对：`ACK-M1-201-0001` 仅在 **GW1** 日志；`ACK-M2-202-0002` 仅在 **GW2** 日志；
   GW1 接收端没有收到 M2#202 的任何指令。

### 3.3 补充场景：错过两窗、未确认原因、迟到转报（`miss`，13 项全过）

- `M1#301` 仅由 GW2 转报，而 GW2 设 `earliest_second=5`：
  RX1 自动发送 → **409 `NO_ELIGIBLE_GATEWAY`**，明细含
  `NOT_STARTED：GW2 设定第 5 秒起才可发，当前第 1 秒`；
  显式指定 GW2 → **409 `GATEWAY_NOT_ELIGIBLE`**。
  tick 到第 2 秒后该帧落为 `unacknowledged / NO_ELIGIBLE_GATEWAY`，
  `GET /frames/M1/301/unacked-reason` 可查到完整 blocked 明细。
- `M2#302` 无任何转报，RX1 记录等待，第 2 秒 RX2 落为
  `unacknowledged / NO_RELAY`；`GET /unacknowledged` 同时返回 301、302。
- 第 2 秒帧终结后补 GW1 转报 M2#302：返回 `late=true, usable=false`，
  note「该帧已在第 2 秒终结为 unacknowledged，转报不会另开窗口」；
  再 tick 到第 3 秒无任何 `downlink_sent`，帧仍未确认、无 downlink。
- 登记 `M1#401 uplink_end=10`（当前时钟 3）：窗口正确锚定为 `RX1=11、RX2=12`，
  证明窗口只按本帧上行结束秒计算，与全局时钟无关。
- 两个未确认帧在两个 UDP 接收端均**零指令**。

## 4. UDP 接收端实收记录（地面真值）

最终一次干净复跑（清空日志并重启三个进程、驱动带运行时间过滤）后
`data/gw1_received.jsonl`（2 条）与 `data/gw2_received.jsonl`（1 条）
的内容（用脚本逐行解析汇总）：

| 接收端 | seq | ack_id | 表/帧 | 窗口/虚拟秒 | decision | 来源 |
| --- | --- | --- | --- | --- | --- | --- |
| GW1（17001） | 1 | `ACK-M1-101-0001` | M1 / 101 | RX1 / 1 | manual_rx1 | 127.0.0.1:51549 |
| GW1（17001） | 2 | `ACK-M1-201-0001` | M1 / 201 | RX1 / 1 | manual_rx1 | 127.0.0.1:51549 |
| GW2（17002） | 1 | `ACK-M2-202-0002` | M2 / 202 | RX2 / 2 | auto_rx2 | 127.0.0.1:51549 |

（三个数据报来自引擎同一个 UDP socket 的临时源端口，本次为 51549，
每次运行端口会变化；接收端 seq 因进程全新且日志清空而从 1 开始。）

在线接口 `GET /gateways/GW1/receipts`、`GET /gateways/GW2/receipts` 经共享/本地
JSONL 读取，返回 count 与上表一致，说明 `/docs` 内也可直接回看“网关实收了什么”。
两个 sim 的标准输出 `data/gw1.sim.stdout.log`、`data/gw2.sim.stdout.log` 均有
「UDP 接收端已监听 …」与每条实收 ACK 的打印；服务器 `data/server.stdout.log`
无 5xx/异常栈。

## 5. 核对过程中发现并修复的问题（真实迭代记录）

1. 引擎重复发送的 409 消息误用了 `DownlinkRecord.window_name`（该字段只在
   `to_dict()` 中），触发 `AttributeError`；由
   `test_rx1_manual_send_picks_first_eligible_and_is_once_only` 捕获，已改为
   按 `window` 计算 `RX1/RX2`，并补了 HTTP 层重复发送测试。
2. OpenAPI `info.contact.url="/docs"` 不是合法绝对 URL，导致 `/openapi.json`
   生成失败（pydantic URL 校验）；已移除该字段，18 路径 OpenAPI 正常。
3. 场景驱动两处“实收核对”日志调用参数个数错误导致场景收尾抛 `TypeError`
   （API 动作本身已成功）；已修复 `Reporter.step` 签名与调用，重跑全绿。
4. tick 的**全局事件** `downlink_sent` 最初未带 `blocked_candidates`，
   场景二无法从 tick 返回直接证明 GW1 被冷却拦截；已把被挡候选明细补进全局事件
   （帧级事件原本就有），重启服务后该断言通过。
5. 一处测试把 GW1 `earliest_second` 设为 7 却在第 1 秒发送，属于测试设定错误；
   已改为不影响首发的冷却参数并加强重置后断言。
6. 为避免 JSONL 追加历史或跨轮重复 `ack_id` 干扰实收断言，驱动的
   `read_receipts` 增加“只采纳本次进程启动后记录（2s 时钟余量）”的过滤；
   随后清空日志、重启三进程做了最终干净复跑，仍为 42/42 通过、实收分布不变。

## 6. 交付物改动清单（相对基线 `294fbe3` 新增）

```
README.md                         实现/运行/规则/API/待补项说明
Dockerfile                        python:3.12-slim + requirements，默认 uvicorn
docker-compose.yml                server + gw1 + gw2 三服务、卷、健康检查
requirements.txt / requirements-dev.txt   锁定运行与测试依赖
.dockerignore / .gitignore
app/__init__.py
app/config.py                     预置 M1/M2、GW1/GW2 与 UDP 目标/日志目录环境变量
app/models 由 main.py 内 Pydantic 模型承担
app/engine.py                     虚拟时钟、帧/窗口状态机、资格与裁决、原因码、事件
app/udp.py                        真实 UDP 发送器 + 测试桩
app/main.py                       18 个 HTTP 路径、错误信封、/docs、实收读取
sim/gateway_udp_sim.py            两个 UDP 网关接收端模拟器（JSONL 实收记录）
scripts/drill_demo.py            三场景可复现实测驱动（42 断言 + JSON 报告）
scripts/run_local.sh              无 Docker 时的本机等价一键启动
tests/test_engine.py              10 个引擎/ UDP 回环测试
tests/test_api.py                 4 个 FastAPI/TestClient 测试
docs/VERIFICATION.md              本报告
docs/drill-transcript.txt         最近一次全量实测逐步记录
docs/pytest-output.txt            14 测试通过输出
data/.gitkeep                     实收日志目录（*.jsonl 已 gitignore）
```

运行期产物 `data/gw1_received.jsonl`、`data/gw2_received.jsonl`、
`docs/drill-result.json`、`.venv/`、`__pycache__/` 均已被 `.gitignore` 忽略。

## 7. 已知限制与下一步（待补项）

- 本沙箱没有 Docker 引擎，**`docker compose up --build` 尚未在本环境实际执行**；
  编排与 Dockerfile 已静态校验，且本机以等价进程拓扑完成全部实测。在装有
  Docker 的目标机上执行 README 的 Compose 命令与容器内 `drill_demo.py all`
  即可做最终闭环（预计 `docs/drill-result.json` 写入共享卷 `/data`）。
- 转报入口为 `/docs` HTTP 提交（题目指定的演练方式）；尚未实现 Semtech
  PUSH_DATA 形式的网关→服务器 UDP 转报。
- 状态为内存态、单实例；无持久化/历史回放、无鉴权、Swagger UI 资源走 CDN。

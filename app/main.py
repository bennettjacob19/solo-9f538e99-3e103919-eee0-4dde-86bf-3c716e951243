"""FastAPI 入口：LoRaWAN Class A 本地下行时序演练的 HTTP 操作面。

在 /docs（Swagger UI）里的标准演练节奏：
1. ``PUT /gateways/GW1|GW2/config`` 设置每台网关“从第几秒可发 / 发完冷却多久”；
2. ``POST /frames`` 登记表的上行帧（表号 + 帧号 + 上行结束秒 t0），或直接
   ``POST /relays`` 按“表号、帧号、上行结束秒、网关”提交转报（未登记会自动建档）；
3. 反复 ``POST /sim/tick`` 逐秒推进：第 t0+1 秒是 RX1（可发可等），
   第 t0+2 秒是 RX2（有合格网关自动发，否则记未确认）；
4. RX1 可用 ``POST /frames/{meter}/{frame}/send`` 手动发，或 ``.../wait`` 记录等待；
5. 两个 UDP 接收端把实收确认指令写入 JSONL，``GET /gateways/{id}/receipts`` 可回看；
6. 按帧查窗口/网关/未确认原因：``GET /frames/{meter}/{frame}``。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .config import METER_SEEDS, RECEIPT_LOG_DIR, gateway_seeds, receipt_log_path
from .engine import DrillError, SimulationEngine
from .udp import UdpDownlinkSender

API_DESCRIPTION = """
## LoRaWAN Class A 本地下行时序演练

**时间模型**：虚拟整数秒时钟，从 `0` 开始，`POST /sim/tick` 每次 +1。
一帧在上行结束秒 `t0` 结束后，只开两个短窗：

- **RX1（第一窗）= t0 + 1 秒**：可以手动发确认（`/send`），也可以等（`/wait` 或直接推进）；
- **RX2（第二窗）= t0 + 2 秒**：tick 到该秒时自动裁决，有合格网关就发，没有就记未确认及原因。

**网关合格条件**：已转报该帧 + 当前秒 ≥ `earliest_second`（起发秒）
+ 当前秒 ≥ `last_send_at + cooldown_seconds`（冷却结束）。冷却按网关全局生效，
会约束其他表的帧。同一表同一帧最多发一次；帧终结后的迟到转报只留痕、不开新窗。

**下行落地**：确认指令以 UDP JSON 数据报发往两台网关模拟接收端
（本机 `127.0.0.1:17001/17002`，Compose 内为 `gw1:17001` / `gw2:17002`），
接收端把实收内容写入 `data/gw1_received.jsonl`、`data/gw2_received.jsonl`。

推荐先看 `GET /` 的快速开始，或直接用 `scripts/drill_demo.py` 跑两个规定实测场景。
"""


class GatewayConfigIn(BaseModel):
    earliest_second: Optional[int] = Field(
        default=None, ge=0, description="该网关从虚拟第几秒起允许发送下行（含该秒）"
    )
    cooldown_seconds: Optional[int] = Field(
        default=None, ge=0, description="每次发完后冷却多少个虚拟秒；第 last_send+cooldown 秒恢复"
    )


class FrameIn(BaseModel):
    meter_id: str = Field(..., description="表号，预置 M1 / M2", examples=["M1"])
    frame_no: int = Field(..., ge=1, description="帧号（同一表内唯一）", examples=[101])
    uplink_end: int = Field(
        ..., ge=0, description="上行结束的虚拟秒 t0；RX1=t0+1，RX2=t0+2", examples=[0]
    )


class RelayIn(BaseModel):
    meter_id: str = Field(..., description="表号", examples=["M1"])
    frame_no: int = Field(..., ge=1, description="帧号", examples=[101])
    uplink_end: int = Field(..., ge=0, description="上行结束秒 t0（须与登记一致）", examples=[0])
    gateway_id: str = Field(..., description="转报该帧的网关 ID：GW1 / GW2", examples=["GW1"])


class AckSendIn(BaseModel):
    window: Optional[int] = Field(
        default=None, ge=1, le=2, description="指定在哪个窗发；缺省按当前时钟自动推断"
    )
    gateway_id: Optional[str] = Field(
        default=None, description="显式指定网关；缺省在合格网关中按 ID 字典序选第一个"
    )


class WaitIn(BaseModel):
    window: int = Field(default=1, ge=1, le=1, description="仅 RX1 可显式等待")


def create_app(engine: Optional[SimulationEngine] = None) -> FastAPI:
    app = FastAPI(
        title="LoRaWAN Class A 本地下行时序演练",
        version="1.0.0",
        description=API_DESCRIPTION,
        contact={"name": "本地 Class A 下行时序演练（/docs 操作面）"},
    )

    if engine is None:
        sender = UdpDownlinkSender()
        engine = SimulationEngine(METER_SEEDS, gateway_seeds(), sender)
    app.state.engine = engine

    @app.exception_handler(DrillError)
    async def _drill_error_handler(_request, exc: DrillError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "details": exc.details,
                }
            },
        )

    # ------------------------------------------------------------------ 根
    @app.get(
        "/",
        response_class=HTMLResponse,
        tags=["0-概览"],
        summary="服务说明与演练步骤",
    )
    def root() -> str:
        return """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<title>LoRaWAN Class A 下行时序演练</title>
<style>body{font-family:system-ui,'PingFang SC','Microsoft YaHei',sans-serif;max-width:860px;margin:32px auto;padding:0 20px;line-height:1.7;color:#1f2937}
code{background:#f3f4f6;padding:2px 6px;border-radius:4px}h1{border-bottom:2px solid #2563eb;padding-bottom:8px}
a.btn{display:inline-block;background:#2563eb;color:#fff!important;padding:8px 18px;border-radius:6px;text-decoration:none;margin-right:10px}
li{margin:4px 0}.muted{color:#6b7280}</style></head><body>
<h1>LoRaWAN Class A 本地下行时序演练</h1>
<p>预置两台表 <code>M1 / M2</code> 与两台网关 <code>GW1 / GW2</code>；两个 UDP 接收端分别模拟网关并记录实收确认指令。</p>
<p><a class="btn" href="/docs">打开 /docs 逐秒操作</a><a class="btn" href="/redoc">ReDoc 文档</a>
<a class="btn" href="/healthz">健康检查</a></p>
<h2>快速演练（/docs 中按序调用）</h2>
<ol>
<li><code>PUT /gateways/GW1/config</code> 与 <code>PUT /gateways/GW2/config</code>：设置 <code>earliest_second</code>（第几秒可发）与 <code>cooldown_seconds</code>（发完冷却）。</li>
<li><code>POST /frames</code> 登记帧 <code>{meter_id, frame_no, uplink_end}</code>（或直接 <code>POST /relays</code> 提交四要素转报）。</li>
<li>同一帧可用 <code>POST /relays</code> 分别让 GW1、GW2 转报（验证重复转报）。</li>
<li>反复 <code>POST /sim/tick</code>：到 <code>t0+1</code> 是 RX1，可 <code>POST /frames/{meter}/{frame}/send</code> 发或 <code>/wait</code> 等；到 <code>t0+2</code> 是 RX2，有合格网关自动发，否则记未确认。</li>
<li><code>GET /frames/{meter_id}/{frame_no}</code> 查窗口状态、转报网关、未确认原因；<code>GET /gateways/{id}/receipts</code> 查 UDP 接收端实收记录。</li>
</ol>
<p class="muted">也可直接运行 <code>scripts/drill_demo.py all</code> 复现“两网关转报同一帧”和“两表争用网关”两个实测场景。</p>
</body></html>"""

    @app.get("/healthz", tags=["0-概览"], summary="健康检查")
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "service": "class-a-downlink-drill", "clock": engine.clock}

    # ------------------------------------------------------------------ 时钟
    @app.post("/sim/reset", tags=["1-时钟与演练"], summary="重置全部演练状态")
    def sim_reset(
        keep_gateway_config: bool = Query(
            default=False, description="为 true 时保留当前网关起发/冷却配置，仅清帧与运行态"
        ),
    ) -> dict[str, Any]:
        return engine.reset(keep_gateway_config=keep_gateway_config)

    @app.post("/sim/tick", tags=["1-时钟与演练"], summary="虚拟时钟推进 1 秒并裁决到点窗口")
    def sim_tick() -> dict[str, Any]:
        return engine.tick()

    @app.get("/clock", tags=["1-时钟与演练"], summary="查看当前虚拟秒")
    def get_clock() -> dict[str, Any]:
        return {"clock": engine.clock}

    @app.get("/sim/state", tags=["1-时钟与演练"], summary="全量快照：时钟/表/网关/帧/事件")
    def sim_state() -> dict[str, Any]:
        return engine.snapshot()

    # ------------------------------------------------------------------ 预置资源
    @app.get("/meters", tags=["2-预置表与网关"], summary="预置的两台抄表表")
    def list_meters() -> dict[str, Any]:
        return {"meters": engine.meter_list()}

    @app.get("/gateways", tags=["2-预置表与网关"], summary="两台网关的配置与当前资格")
    def list_gateways() -> dict[str, Any]:
        return {"clock": engine.clock, "gateways": engine.gateway_list()}

    @app.put(
        "/gateways/{gateway_id}/config",
        tags=["2-预置表与网关"],
        summary="设置网关从第几秒可发、发完冷却多久",
    )
    def update_gateway_config(gateway_id: str, body: GatewayConfigIn) -> dict[str, Any]:
        view = engine.update_gateway_config(
            gateway_id,
            earliest_second=body.earliest_second,
            cooldown_seconds=body.cooldown_seconds,
        )
        return {"updated": True, "gateway": view}

    @app.get(
        "/gateways/{gateway_id}/receipts",
        tags=["2-预置表与网关"],
        summary="读取该网关 UDP 接收端实际记录的确认指令",
    )
    def gateway_receipts(
        gateway_id: str,
        limit: int = Query(default=200, ge=1, le=1000, description="最多返回最近多少条"),
    ) -> dict[str, Any]:
        if gateway_id not in engine.gateways:
            raise DrillError(
                404,
                "UNKNOWN_GATEWAY",
                f"未知网关 {gateway_id}",
                {"gateway_ids": sorted(engine.gateways)},
            )
        path = Path(receipt_log_path(gateway_id))
        receipts: list[dict[str, Any]] = []
        if path.exists():
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]
            for line in lines:
                line = line.strip()
                if not line:
                    continue
                try:
                    receipts.append(json.loads(line))
                except json.JSONDecodeError:
                    receipts.append({"raw_line": line})
        return {
            "gateway_id": gateway_id,
            "log_path": str(path),
            "log_exists": path.exists(),
            "count": len(receipts),
            "receipts": receipts,
        }

    # ------------------------------------------------------------------ 上行 / 转报
    @app.post("/frames", tags=["3-上行帧与转报"], summary="登记一帧上行（表号/帧号/上行结束秒）")
    def create_frame(body: FrameIn) -> dict[str, Any]:
        frame = engine.register_frame(body.meter_id, body.frame_no, body.uplink_end)
        return {"created": True, "frame": engine.frame_dict(frame)}

    @app.get("/frames", tags=["3-上行帧与转报"], summary="帧列表（可按状态过滤）")
    def list_frames(
        status: Optional[str] = Query(
            default=None,
            pattern="^(pending|acked|unacknowledged)$",
            description="按状态过滤：pending / acked / unacknowledged",
        ),
    ) -> dict[str, Any]:
        return {"clock": engine.clock, "frames": engine.list_frames(status=status)}

    @app.post(
        "/relays",
        tags=["3-上行帧与转报"],
        summary="提交网关转报（表号、帧号、上行结束秒、网关）",
    )
    def submit_relay(body: RelayIn) -> dict[str, Any]:
        frame, relay = engine.submit_relay(
            body.meter_id, body.frame_no, body.uplink_end, body.gateway_id
        )
        return {
            "accepted": True,
            "relay": engine._relay_dict(relay),  # noqa: SLF001 - 同一应用内只读视图
            "frame": engine.frame_dict(frame),
        }

    @app.get(
        "/frames/{meter_id}/{frame_no}",
        tags=["4-窗口裁决与查询"],
        summary="按帧查窗口状态、转报网关资格与未确认原因",
    )
    def get_frame(meter_id: str, frame_no: int) -> dict[str, Any]:
        frame = engine._get_frame(meter_id, frame_no)  # noqa: SLF001
        return {"frame": engine.frame_dict(frame)}

    @app.get(
        "/frames/{meter_id}/{frame_no}/unacked-reason",
        tags=["4-窗口裁决与查询"],
        summary="按帧查未确认原因（已确认则返回 unacknowledged=false）",
    )
    def get_unacked_reason(meter_id: str, frame_no: int) -> dict[str, Any]:
        frame = engine._get_frame(meter_id, frame_no)  # noqa: SLF001
        return {
            "meter_id": meter_id,
            "frame_no": frame_no,
            "status": frame.status,
            "unacknowledged": frame.status == "unacknowledged",
            "code": frame.unacked_code,
            "reason": frame.unacked_reason,
        }

    # ------------------------------------------------------------------ 下行决策
    @app.post(
        "/frames/{meter_id}/{frame_no}/send",
        tags=["4-窗口裁决与查询"],
        summary="在开窗秒手动发出确认（主要用于 RX1；缺省自动选合格网关）",
    )
    def send_ack(meter_id: str, frame_no: int, body: AckSendIn) -> dict[str, Any]:
        record = engine.send_ack(
            meter_id, frame_no, window=body.window, gateway_id=body.gateway_id
        )
        return {"sent": True, "downlink": record.to_dict()}

    @app.post(
        "/frames/{meter_id}/{frame_no}/wait",
        tags=["4-窗口裁决与查询"],
        summary="RX1 选择等待（也可直接 tick 进入 RX2）",
    )
    def wait_window(meter_id: str, frame_no: int, body: WaitIn) -> dict[str, Any]:
        win = engine.wait_window(meter_id, frame_no, window=body.window)
        return {"waited": True, "window": win.to_dict()}

    # ------------------------------------------------------------------ 汇总查询
    @app.get("/unacknowledged", tags=["5-汇总查询"], summary="所有未确认帧及原因")
    def list_unacknowledged() -> dict[str, Any]:
        frames = engine.list_unacknowledged()
        return {"clock": engine.clock, "count": len(frames), "frames": frames}

    @app.get("/downlinks", tags=["5-汇总查询"], summary="引擎已发出的全部确认指令（含 UDP 目标）")
    def list_downlinks() -> dict[str, Any]:
        items = engine.list_downlinks()
        return {"clock": engine.clock, "count": len(items), "downlinks": items}

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    host = os.environ.get("APP_HOST", "127.0.0.1")
    port = int(os.environ.get("APP_PORT", "8000"))
    uvicorn.run("app.main:app", host=host, port=port, reload=False)

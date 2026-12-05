"""Class A 下行时序演练核心引擎。

时间模型
--------
- 演练有一个整数“虚拟秒”时钟 ``clock``，从 0 开始，只能通过 ``POST /sim/tick`` 每秒 +1。
- 一帧上行在 ``uplink_end = t0`` 秒结束：
  - RX1（第一窗）在 ``t0 + 1`` 秒；该窗允许演练者“发”或“等”；
  - RX2（第二窗）在 ``t0 + 2`` 秒；推进到该秒时自动裁决：有合格网关就发，否则记未确认。
- “合格网关”必须同时满足：
  1. 已经转报过该 ``(meter_id, frame_no)`` 帧（重复转报只计一次候选）；
  2. 当前虚拟秒 >= 网关 ``earliest_second``（从第几秒可发）；
  3. 当前虚拟秒 >= 网关 ``last_send_at + cooldown_seconds``（发完冷却已结束）。
- 冷却按网关全局生效：GW1 给 M1 发过之后，M2 的帧在冷却期内也不能再用 GW1。
- 同一 ``(meter_id, frame_no)`` 最多发出一条确认；帧终结（acked/unacknowledged）后
  收到的转报一律标记为迟到，不会重新打开任何窗口。

所有方法都在同一把可重入锁下操作，FastAPI 同步端点在线程池中调用也是安全的。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import GatewaySeed
from .udp import DownlinkSender

RX1_OFFSET = 1
RX2_OFFSET = 2


class DrillError(Exception):
    """业务规则错误，由 main 层转成 HTTP 响应。"""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}


@dataclass
class Gateway:
    gateway_id: str
    label: str
    udp_host: str
    udp_port: int
    earliest_second: int = 0
    cooldown_seconds: int = 0
    last_send_at: Optional[int] = None
    send_count: int = 0

    def timing_blocks(self, at_second: int) -> list[str]:
        """返回当前秒下阻止该网关发送的原因列表；空列表表示时间条件合格。"""
        blocks: list[str] = []
        if at_second < self.earliest_second:
            blocks.append(
                f"NOT_STARTED：{self.gateway_id} 设定第 {self.earliest_second} 秒起才可发，"
                f"当前第 {at_second} 秒"
            )
        if self.last_send_at is not None:
            available_at = self.last_send_at + self.cooldown_seconds
            if at_second < available_at:
                blocks.append(
                    f"COOLDOWN：{self.gateway_id} 第 {self.last_send_at} 秒发过确认，"
                    f"冷却 {self.cooldown_seconds} 秒，第 {available_at} 秒才恢复"
                    f"（当前第 {at_second} 秒）"
                )
        return blocks

    def availability(self, at_second: int) -> dict[str, Any]:
        blocks = self.timing_blocks(at_second)
        cooldown_until = (
            self.last_send_at + self.cooldown_seconds
            if self.last_send_at is not None
            else None
        )
        return {
            "gateway_id": self.gateway_id,
            "label": self.label,
            "udp_target": f"{self.udp_host}:{self.udp_port}",
            "earliest_second": self.earliest_second,
            "cooldown_seconds": self.cooldown_seconds,
            "last_send_at": self.last_send_at,
            "cooldown_until": cooldown_until,
            "current_second": at_second,
            "eligible_now": not blocks,
            "block_reasons": blocks,
            "send_count": self.send_count,
        }

    def to_config_dict(self) -> dict[str, Any]:
        return {
            "gateway_id": self.gateway_id,
            "label": self.label,
            "udp_host": self.udp_host,
            "udp_port": self.udp_port,
            "udp_target": f"{self.udp_host}:{self.udp_port}",
            "earliest_second": self.earliest_second,
            "cooldown_seconds": self.cooldown_seconds,
            "last_send_at": self.last_send_at,
            "send_count": self.send_count,
        }


@dataclass
class RelayRecord:
    seq: int
    gateway_id: str
    relay_at: int  # 提交转报时的虚拟时钟秒
    uplink_end: int
    late: bool
    usable: bool
    note: str


@dataclass
class WindowState:
    window: int  # 1=RX1, 2=RX2
    offset: int
    open_second: int  # 绝对虚拟秒 t0 + offset
    state: str = "scheduled"
    # scheduled -> open -> sent / waited / expired / missed / cancelled
    opened_at: Optional[int] = None
    decided_at: Optional[int] = None
    gateway_id: Optional[str] = None
    detail: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "window": self.window,
            "name": "RX1" if self.window == 1 else "RX2",
            "offset_after_uplink_end": self.offset,
            "open_second": self.open_second,
            "state": self.state,
            "opened_at": self.opened_at,
            "decided_at": self.decided_at,
            "gateway_id": self.gateway_id,
            "detail": self.detail,
        }


@dataclass
class DownlinkRecord:
    ack_id: str
    meter_id: str
    frame_no: int
    gateway_id: str
    window: int
    send_second: int
    decision: str  # manual_rx1 / manual_rx2 / auto_rx2
    udp_host: str
    udp_port: int
    payload: dict[str, Any]
    wall_sent: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "ack_id": self.ack_id,
            "meter_id": self.meter_id,
            "frame_no": self.frame_no,
            "gateway_id": self.gateway_id,
            "window": self.window,
            "window_name": "RX1" if self.window == 1 else "RX2",
            "send_second": self.send_second,
            "decision": self.decision,
            "udp_target": f"{self.udp_host}:{self.udp_port}",
            "payload": self.payload,
            "wall_sent": self.wall_sent,
        }


@dataclass
class Frame:
    meter_id: str
    frame_no: int
    uplink_end: int
    registered_at: int
    windows: dict[int, WindowState]
    relays: list[RelayRecord] = field(default_factory=list)
    status: str = "pending"  # pending / acked / unacknowledged
    downlink: Optional[DownlinkRecord] = None
    unacked_code: Optional[str] = None
    unacked_reason: Optional[dict[str, Any]] = None
    resolved_at: Optional[int] = None
    events: list[dict[str, Any]] = field(default_factory=list)


class SimulationEngine:
    """演练状态与裁决逻辑（单进程内存态）。"""

    def __init__(
        self,
        meters: list[dict[str, str]],
        gateway_seeds: list[GatewaySeed],
        sender: DownlinkSender,
    ) -> None:
        self._lock = threading.RLock()
        self._sender = sender
        self.meters: dict[str, dict[str, str]] = {m["meter_id"]: dict(m) for m in meters}
        self._gateway_seeds = list(gateway_seeds)
        self.gateways: dict[str, Gateway] = {}
        for seed in gateway_seeds:
            self.gateways[seed.gateway_id] = self._gateway_from_seed(seed)
        self.clock: int = 0
        self.frames: dict[tuple[str, int], Frame] = {}
        self.events: list[dict[str, Any]] = []
        self._event_seq = 0
        self._relay_seq = 0
        self._ack_seq = 0

    @staticmethod
    def _gateway_from_seed(seed: GatewaySeed) -> Gateway:
        return Gateway(
            gateway_id=seed.gateway_id,
            label=seed.label,
            udp_host=seed.udp_host,
            udp_port=seed.udp_port,
            earliest_second=seed.earliest_second,
            cooldown_seconds=seed.cooldown_seconds,
        )

    # ------------------------------------------------------------------ 重置
    def reset(self, keep_gateway_config: bool = False) -> dict[str, Any]:
        with self._lock:
            self.clock = 0
            self.frames.clear()
            self.events.clear()
            self._event_seq = 0
            self._relay_seq = 0
            self._ack_seq = 0
            if not keep_gateway_config:
                self.gateways = {
                    s.gateway_id: self._gateway_from_seed(s) for s in self._gateway_seeds
                }
            else:
                for gw in self.gateways.values():
                    gw.last_send_at = None
                    gw.send_count = 0
            self._log_event("sim_reset", keep_gateway_config=keep_gateway_config)
            return self.snapshot()

    # ------------------------------------------------------------------ 事件
    def _log_event(self, kind: str, **data: Any) -> dict[str, Any]:
        self._event_seq += 1
        event = {
            "seq": self._event_seq,
            "at_second": self.clock,
            "kind": kind,
            **data,
        }
        self.events.append(event)
        if len(self.events) > 5000:
            self.events = self.events[-5000:]
        return event

    def _frame_event(self, frame: Frame, kind: str, **data: Any) -> dict[str, Any]:
        event = {
            "at_second": self.clock,
            "kind": kind,
            "meter_id": frame.meter_id,
            "frame_no": frame.frame_no,
            **data,
        }
        frame.events.append(event)
        return event

    # ------------------------------------------------------------------ 时钟
    def tick(self) -> dict[str, Any]:
        """虚拟时钟前进 1 秒，并触发到达边界的窗口裁决。"""
        with self._lock:
            self.clock += 1
            start = len(self.events)
            for frame in list(self.frames.values()):
                self._advance_frame(frame, self.clock)
            new_events = self.events[start:]
            return {"clock": self.clock, "events": new_events}

    def _advance_frame(self, frame: Frame, t: int) -> None:
        if frame.status != "pending":
            return
        w1 = frame.windows[RX1_OFFSET]
        w2 = frame.windows[RX2_OFFSET]

        if w1.state == "scheduled" and t >= w1.open_second:
            w1.state = "open"
            w1.opened_at = t
            ev = self._frame_event(
                frame,
                "window_open",
                window=1,
                window_name="RX1",
                window_second=w1.open_second,
                tick_second=t,
            )
            self._log_event(
                "window_open",
                meter_id=frame.meter_id,
                frame_no=frame.frame_no,
                window=1,
                window_second=w1.open_second,
                event=ev,
            )

        if w2.state == "scheduled" and t >= w2.open_second:
            # 进入 RX2 裁决秒：若 RX1 一直没有动作，将其记为过期（等价于“等到第二窗”）。
            if w1.state == "open":
                w1.state = "expired"
                w1.decided_at = t
                w1.detail = "RX1 未发送也未显式等待，推进到 RX2 时自动结束"
                self._frame_event(
                    frame,
                    "window_expired",
                    window=1,
                    at=t,
                    detail=w1.detail,
                )
            self._resolve_rx2(frame, t)

    # ------------------------------------------------------------ 网关配置
    def update_gateway_config(
        self,
        gateway_id: str,
        earliest_second: Optional[int] = None,
        cooldown_seconds: Optional[int] = None,
    ) -> dict[str, Any]:
        with self._lock:
            gw = self.gateways.get(gateway_id)
            if gw is None:
                raise DrillError(
                    404,
                    "UNKNOWN_GATEWAY",
                    f"未知网关 {gateway_id}，预置网关为 {sorted(self.gateways)}",
                    {"gateway_ids": sorted(self.gateways)},
                )
            if earliest_second is not None:
                gw.earliest_second = earliest_second
            if cooldown_seconds is not None:
                gw.cooldown_seconds = cooldown_seconds
            self._log_event(
                "gateway_config_updated",
                gateway_id=gateway_id,
                earliest_second=gw.earliest_second,
                cooldown_seconds=gw.cooldown_seconds,
            )
            return gw.availability(self.clock)

    # ------------------------------------------------------------ 帧与转报
    def register_frame(
        self, meter_id: str, frame_no: int, uplink_end: int
    ) -> Frame:
        with self._lock:
            if meter_id not in self.meters:
                raise DrillError(
                    404,
                    "UNKNOWN_METER",
                    f"未知表号 {meter_id}，预置表为 {sorted(self.meters)}",
                    {"meter_ids": sorted(self.meters)},
                )
            key = (meter_id, frame_no)
            if key in self.frames:
                existing = self.frames[key]
                raise DrillError(
                    409,
                    "FRAME_ALREADY_REGISTERED",
                    f"帧 {meter_id}#{frame_no} 已登记（上行结束秒 {existing.uplink_end}）",
                    {"frame": self.frame_dict(existing)},
                )
            frame = self._new_frame(meter_id, frame_no, uplink_end)
            self.frames[key] = frame
            ev = self._frame_event(
                frame,
                "uplink_registered",
                uplink_end=uplink_end,
                rx1_second=frame.windows[1].open_second,
                rx2_second=frame.windows[2].open_second,
            )
            self._log_event(
                "uplink_registered",
                meter_id=meter_id,
                frame_no=frame_no,
                uplink_end=uplink_end,
                rx1_second=frame.windows[1].open_second,
                rx2_second=frame.windows[2].open_second,
                event=ev,
            )
            return frame

    def _new_frame(self, meter_id: str, frame_no: int, uplink_end: int) -> Frame:
        return Frame(
            meter_id=meter_id,
            frame_no=frame_no,
            uplink_end=uplink_end,
            registered_at=self.clock,
            windows={
                1: WindowState(1, RX1_OFFSET, uplink_end + RX1_OFFSET),
                2: WindowState(2, RX2_OFFSET, uplink_end + RX2_OFFSET),
            },
        )

    def submit_relay(
        self,
        meter_id: str,
        frame_no: int,
        uplink_end: int,
        gateway_id: str,
    ) -> tuple[Frame, RelayRecord]:
        """提交一次“网关转报上行帧”。

        载荷四要素：表号、帧号、上行结束秒、网关。若帧尚未登记，则按上行结束秒
        自动建档（转报本身即代表上行已发生）；已登记则校验上行结束秒一致。
        """
        with self._lock:
            if meter_id not in self.meters:
                raise DrillError(
                    404,
                    "UNKNOWN_METER",
                    f"未知表号 {meter_id}，预置表为 {sorted(self.meters)}",
                    {"meter_ids": sorted(self.meters)},
                )
            gw = self.gateways.get(gateway_id)
            if gw is None:
                raise DrillError(
                    404,
                    "UNKNOWN_GATEWAY",
                    f"未知网关 {gateway_id}，预置网关为 {sorted(self.gateways)}",
                    {"gateway_ids": sorted(self.gateways)},
                )

            key = (meter_id, frame_no)
            frame = self.frames.get(key)
            if frame is None:
                frame = self._new_frame(meter_id, frame_no, uplink_end)
                self.frames[key] = frame
                self._frame_event(
                    frame,
                    "uplink_registered",
                    uplink_end=uplink_end,
                    rx1_second=frame.windows[1].open_second,
                    rx2_second=frame.windows[2].open_second,
                    via="relay_submission",
                )
            elif frame.uplink_end != uplink_end:
                raise DrillError(
                    409,
                    "UPLINK_END_MISMATCH",
                    f"转报的上行结束秒 {uplink_end} 与已登记值 {frame.uplink_end} 不一致",
                    {
                        "meter_id": meter_id,
                        "frame_no": frame_no,
                        "registered_uplink_end": frame.uplink_end,
                        "submitted_uplink_end": uplink_end,
                    },
                )

            t = self.clock
            rx2_second = frame.uplink_end + RX2_OFFSET
            # 帧已终结，或当前秒已越过 RX2 边界：转报只能留痕，不能再参与裁决。
            late = frame.status != "pending" or t > rx2_second
            if late:
                if frame.status != "pending":
                    note = (
                        f"迟到转报：该帧已在第 {frame.resolved_at} 秒终结为 "
                        f"{frame.status}，转报不会另开窗口"
                    )
                else:
                    note = (
                        f"迟到转报：RX2 在第 {rx2_second} 秒，当前已第 {t} 秒，"
                        f"转报不能另开窗口"
                    )
                usable = False
            else:
                note = f"转报已受理（虚拟第 {t} 秒），可用于 RX1/RX2 裁决"
                usable = True

            self._relay_seq += 1
            relay = RelayRecord(
                seq=self._relay_seq,
                gateway_id=gateway_id,
                relay_at=t,
                uplink_end=uplink_end,
                late=late,
                usable=usable,
                note=note,
            )
            frame.relays.append(relay)
            self._frame_event(
                frame,
                "relay_submitted",
                relay_seq=relay.seq,
                gateway_id=gateway_id,
                relay_at=t,
                late=late,
                usable=usable,
                note=note,
            )
            self._log_event(
                "relay_submitted",
                meter_id=meter_id,
                frame_no=frame_no,
                gateway_id=gateway_id,
                relay_at=t,
                late=late,
                usable=usable,
            )
            if late:
                self._log_event(
                    "late_relay_recorded",
                    meter_id=meter_id,
                    frame_no=frame_no,
                    gateway_id=gateway_id,
                    note=note,
                )
            return frame, relay

    # ------------------------------------------------------------ 资格计算
    def _first_relay_gateway_ids(self, frame: Frame) -> dict[str, RelayRecord]:
        """每个网关只取其最早一条转报作为候选依据（重复转报不重复计票）。"""
        first: dict[str, RelayRecord] = {}
        for relay in frame.relays:
            if relay.gateway_id not in first:
                first[relay.gateway_id] = relay
        return first

    def _candidates(
        self, frame: Frame, t: int
    ) -> tuple[list[Gateway], list[dict[str, Any]]]:
        """返回 (合格网关列表（按 ID 字典序）, 被挡候选明细)。"""
        eligible: list[Gateway] = []
        blocked: list[dict[str, Any]] = []
        for gid, relay in self._first_relay_gateway_ids(frame).items():
            gw = self.gateways[gid]
            if not relay.usable:
                blocked.append(
                    {
                        "gateway_id": gid,
                        "relay_at": relay.relay_at,
                        "usable": False,
                        "blocks": [f"LATE_RELAY：{relay.note}"],
                        "gateway": gw.availability(t),
                    }
                )
                continue
            reasons = gw.timing_blocks(t)
            entry = {
                "gateway_id": gid,
                "relay_at": relay.relay_at,
                "usable": True,
                "blocks": reasons,
                "gateway": gw.availability(t),
            }
            if reasons:
                blocked.append(entry)
            else:
                eligible.append(gw)
        eligible.sort(key=lambda g: g.gateway_id)
        return eligible, blocked

    def _unacked_reason(
        self, frame: Frame, t: int, blocked: list[dict[str, Any]]
    ) -> tuple[str, dict[str, Any]]:
        if not frame.relays:
            code = "NO_RELAY"
            reason = {
                "code": code,
                "message": "没有任何网关转报该帧，RX2 无候选网关",
                "at_second": t,
                "rx2_second": frame.uplink_end + RX2_OFFSET,
                "relay_gateway_ids": [],
                "blocked_gateways": [],
            }
            return code, reason

        usable_relays = [r for r in frame.relays if r.usable]
        if not usable_relays:
            code = "LATE_RELAY_ONLY"
            reason = {
                "code": code,
                "message": "所有转报均为迟到转报，不能用于开窗发确认",
                "at_second": t,
                "rx2_second": frame.uplink_end + RX2_OFFSET,
                "relay_gateway_ids": sorted({r.gateway_id for r in frame.relays}),
                "blocked_gateways": blocked,
            }
            return code, reason

        code = "NO_ELIGIBLE_GATEWAY"
        reason = {
            "code": code,
            "message": "有网关转报该帧，但 RX2 时刻没有网关同时满足“已转报 + 起发秒已到 + 冷却结束”",
            "at_second": t,
            "rx2_second": frame.uplink_end + RX2_OFFSET,
            "relay_gateway_ids": sorted({r.gateway_id for r in frame.relays}),
            "blocked_gateways": blocked,
        }
        return code, reason

    # ------------------------------------------------------------ 发确认
    def _issue_ack(
        self,
        frame: Frame,
        gw: Gateway,
        window: int,
        decision: str,
        t: int,
        blocked_summary: Optional[list[dict[str, Any]]] = None,
    ) -> DownlinkRecord:
        self._ack_seq += 1
        ack_id = f"ACK-{frame.meter_id}-{frame.frame_no}-{self._ack_seq:04d}"
        meter = self.meters[frame.meter_id]
        payload: dict[str, Any] = {
            "protocol": "class-a-ack-drill/1",
            "kind": "downlink_ack_command",
            "ack_id": ack_id,
            "meter_id": frame.meter_id,
            "meter_label": meter.get("label", frame.meter_id),
            "frame_no": frame.frame_no,
            "uplink_end": frame.uplink_end,
            "window": window,
            "window_name": "RX1" if window == 1 else "RX2",
            "window_second": frame.uplink_end + window,
            "virtual_send_second": t,
            "gateway_id": gw.gateway_id,
            "gateway_label": gw.label,
            "decision": decision,
            "issued_wall_ts": time.time(),
        }
        # 先经 UDP 发出；发送异常则不改动裁决状态（由调用方转成 502）。
        self._sender.send_json(gw.udp_host, gw.udp_port, payload)

        record = DownlinkRecord(
            ack_id=ack_id,
            meter_id=frame.meter_id,
            frame_no=frame.frame_no,
            gateway_id=gw.gateway_id,
            window=window,
            send_second=t,
            decision=decision,
            udp_host=gw.udp_host,
            udp_port=gw.udp_port,
            payload=payload,
            wall_sent=time.time(),
        )
        frame.downlink = record
        frame.status = "acked"
        frame.resolved_at = t
        gw.last_send_at = t
        gw.send_count += 1

        self._frame_event(
            frame,
            "downlink_sent",
            ack_id=ack_id,
            gateway_id=gw.gateway_id,
            window=window,
            send_second=t,
            decision=decision,
            udp_target=f"{gw.udp_host}:{gw.udp_port}",
            blocked_candidates=blocked_summary or [],
        )
        self._log_event(
            "downlink_sent",
            ack_id=ack_id,
            meter_id=frame.meter_id,
            frame_no=frame.frame_no,
            gateway_id=gw.gateway_id,
            window=window,
            send_second=t,
            decision=decision,
            udp_target=f"{gw.udp_host}:{gw.udp_port}",
            blocked_candidates=blocked_summary or [],
        )
        return record

    def send_ack(
        self,
        meter_id: str,
        frame_no: int,
        window: Optional[int] = None,
        gateway_id: Optional[str] = None,
    ) -> DownlinkRecord:
        """在当前开窗秒发出确认（第一窗手动；第二窗一般由 tick 自动触发）。"""
        with self._lock:
            frame = self._get_frame(meter_id, frame_no)
            t = self.clock

            if frame.status == "acked" and frame.downlink is not None:
                dl = frame.downlink
                window_name = "RX1" if dl.window == 1 else "RX2"
                raise DrillError(
                    409,
                    "FRAME_ALREADY_ACKED",
                    f"帧 {meter_id}#{frame_no} 已在第 {dl.send_second} 秒经 "
                    f"{dl.gateway_id}（{window_name}）发出确认 "
                    f"{dl.ack_id}；同一表同一帧最多发一次",
                    {"downlink": dl.to_dict()},
                )
            if frame.status == "unacknowledged":
                raise DrillError(
                    409,
                    "FRAME_UNACKNOWLEDGED",
                    f"帧 {meter_id}#{frame_no} 已判定未确认，不能再发",
                    {"unacked_reason": frame.unacked_reason},
                )

            if window is None:
                if t == frame.uplink_end + RX1_OFFSET:
                    window = 1
                elif t == frame.uplink_end + RX2_OFFSET:
                    window = 2
                else:
                    raise DrillError(
                        409,
                        "NO_OPEN_WINDOW",
                        f"当前虚拟第 {t} 秒，帧 {meter_id}#{frame_no} 的窗口在第 "
                        f"{frame.uplink_end + 1}（RX1）/ {frame.uplink_end + 2}（RX2）秒",
                        {
                            "current_second": t,
                            "rx1_second": frame.uplink_end + 1,
                            "rx2_second": frame.uplink_end + 2,
                        },
                    )
            if window not in (1, 2):
                raise DrillError(422, "BAD_WINDOW", "window 只允许 1（RX1）或 2（RX2）")

            window_second = frame.uplink_end + window
            if t != window_second:
                raise DrillError(
                    409,
                    "WINDOW_NOT_OPEN",
                    f"{window} 号窗（{'RX1' if window == 1 else 'RX2'}）对应第 "
                    f"{window_second} 秒，当前为第 {t} 秒；请先用 /sim/tick 逐秒推进",
                    {
                        "current_second": t,
                        "window": window,
                        "window_second": window_second,
                    },
                )

            eligible, blocked = self._candidates(frame, t)
            blocked_summary = [
                {"gateway_id": b["gateway_id"], "blocks": b["blocks"]} for b in blocked
            ]

            if gateway_id is not None:
                gw = self.gateways.get(gateway_id)
                if gw is None:
                    raise DrillError(
                        404,
                        "UNKNOWN_GATEWAY",
                        f"未知网关 {gateway_id}",
                        {"gateway_ids": sorted(self.gateways)},
                    )
                relay = self._first_relay_gateway_ids(frame).get(gateway_id)
                if relay is None:
                    raise DrillError(
                        409,
                        "GATEWAY_HAS_NOT_RELAYED",
                        f"网关 {gateway_id} 尚未转报帧 {meter_id}#{frame_no}，不能用它发确认",
                        {
                            "gateway_id": gateway_id,
                            "relayed_gateway_ids": sorted(
                                self._first_relay_gateway_ids(frame)
                            ),
                        },
                    )
                if not relay.usable:
                    raise DrillError(
                        409,
                        "LATE_RELAY_NOT_USABLE",
                        f"网关 {gateway_id} 的转报是迟到转报，不能用于开窗",
                        {"relay": self._relay_dict(relay)},
                    )
                reasons = gw.timing_blocks(t)
                if reasons:
                    raise DrillError(
                        409,
                        "GATEWAY_NOT_ELIGIBLE",
                        f"网关 {gateway_id} 在第 {t} 秒不满足发送条件",
                        {"gateway": gw.availability(t), "blocks": reasons},
                    )
                chosen = gw
            else:
                if not eligible:
                    code, reason = self._unacked_reason(frame, t, blocked)
                    raise DrillError(
                        409,
                        "NO_ELIGIBLE_GATEWAY",
                        f"第 {t} 秒 {window} 号窗没有可用网关：必须已转报该帧且起发秒/冷却条件满足",
                        reason,
                    )
                # 确定性选择：合格网关中按 ID 字典序取第一个，便于演练复现。
                chosen = eligible[0]

            decision = "manual_rx1" if window == 1 else "manual_rx2"
            record = self._issue_ack(
                frame, chosen, window, decision, t, blocked_summary=blocked_summary
            )

            win = frame.windows[window]
            win.state = "sent"
            win.decided_at = t
            win.gateway_id = chosen.gateway_id
            win.detail = (
                f"{'演练者手动' if gateway_id is not None else '自动选择（字典序首个合格网关）'}"
                f"经 {chosen.gateway_id} 发出"
            )

            other = frame.windows[3 - window]
            if window == 1 and other.state == "scheduled":
                other.state = "cancelled"
                other.detail = "RX1 已发出确认，同一帧最多一次，RX2 不再开启"
            if window == 2 and frame.windows[1].state == "open":
                frame.windows[1].state = "expired"
                frame.windows[1].decided_at = t
                frame.windows[1].detail = "RX1 未发送，RX2 自动发出确认"

            return record

    def wait_window(self, meter_id: str, frame_no: int, window: int = 1) -> WindowState:
        """在第一窗显式记录“本窗等待”（也可以什么都不做直接推进到第二窗）。"""
        with self._lock:
            if window != 1:
                raise DrillError(422, "BAD_WINDOW", "显式等待只适用于第一窗 RX1")
            frame = self._get_frame(meter_id, frame_no)
            t = self.clock
            if frame.status != "pending":
                raise DrillError(
                    409,
                    "FRAME_TERMINAL",
                    f"帧 {meter_id}#{frame_no} 已终结为 {frame.status}，不能再记录等待",
                    {"status": frame.status},
                )
            win = frame.windows[1]
            if t != win.open_second:
                raise DrillError(
                    409,
                    "WINDOW_NOT_OPEN",
                    f"RX1 对应第 {win.open_second} 秒，当前第 {t} 秒",
                    {"current_second": t, "window_second": win.open_second},
                )
            if win.state == "sent":
                raise DrillError(409, "WINDOW_ALREADY_SENT", "RX1 已经发出确认")
            win.state = "waited"
            win.decided_at = t
            win.detail = "演练者选择 RX1 等待：不发送，继续推进到 RX2 自动裁决"
            self._frame_event(
                frame, "window_wait", window=1, at=t, detail=win.detail
            )
            self._log_event(
                "window_wait", meter_id=meter_id, frame_no=frame_no, at_second=t
            )
            return win

    def _resolve_rx2(self, frame: Frame, t: int) -> None:
        """第二窗自动裁决：有合格网关就发，否则记未确认及原因。"""
        w2 = frame.windows[2]
        w2.state = "open"
        w2.opened_at = t
        eligible, blocked = self._candidates(frame, t)
        blocked_summary = [
            {"gateway_id": b["gateway_id"], "blocks": b["blocks"]} for b in blocked
        ]

        if eligible:
            chosen = eligible[0]  # 字典序首个合格网关，确定性
            record = self._issue_ack(
                frame,
                chosen,
                window=2,
                decision="auto_rx2",
                t=t,
                blocked_summary=blocked_summary,
            )
            w2.state = "sent"
            w2.decided_at = t
            w2.gateway_id = chosen.gateway_id
            w2.detail = (
                f"RX2 自动裁决：{len(eligible)} 个合格网关，按 ID 字典序选择 "
                f"{chosen.gateway_id}（ack {record.ack_id}）"
            )
            if frame.windows[1].state == "open":
                frame.windows[1].state = "expired"
                frame.windows[1].decided_at = t
                frame.windows[1].detail = "RX1 未发送，RX2 自动发出确认"
            self._frame_event(
                frame,
                "window_resolved",
                window=2,
                result="sent",
                gateway_id=chosen.gateway_id,
                ack_id=record.ack_id,
            )
            return

        code, reason = self._unacked_reason(frame, t, blocked)
        frame.status = "unacknowledged"
        frame.unacked_code = code
        frame.unacked_reason = reason
        frame.resolved_at = t
        w2.state = "missed"
        w2.decided_at = t
        w2.detail = f"RX2 无可用网关，记未确认：{code}"
        if frame.windows[1].state == "open":
            frame.windows[1].state = "expired"
            frame.windows[1].decided_at = t
            frame.windows[1].detail = "RX1 未发送，RX2 也无可用网关"
        self._frame_event(
            frame,
            "frame_unacknowledged",
            code=code,
            reason=reason,
        )
        self._log_event(
            "frame_unacknowledged",
            meter_id=frame.meter_id,
            frame_no=frame.frame_no,
            code=code,
            at_second=t,
        )

    # ------------------------------------------------------------------ 查询
    def _get_frame(self, meter_id: str, frame_no: int) -> Frame:
        frame = self.frames.get((meter_id, frame_no))
        if frame is None:
            raise DrillError(
                404,
                "FRAME_NOT_FOUND",
                f"找不到帧 {meter_id}#{frame_no}，请先登记上行或提交转报",
                {
                    "known_frames": [
                        {"meter_id": m, "frame_no": n} for (m, n) in self.frames
                    ]
                },
            )
        return frame

    @staticmethod
    def _relay_dict(r: RelayRecord) -> dict[str, Any]:
        return {
            "seq": r.seq,
            "gateway_id": r.gateway_id,
            "relay_at": r.relay_at,
            "uplink_end": r.uplink_end,
            "late": r.late,
            "usable": r.usable,
            "note": r.note,
        }

    def frame_dict(self, frame: Frame) -> dict[str, Any]:
        t = self.clock
        relay_gw_ids = sorted({r.gateway_id for r in frame.relays})
        gateway_views = [self.gateways[gid].availability(t) for gid in relay_gw_ids]
        return {
            "meter_id": frame.meter_id,
            "meter_label": self.meters[frame.meter_id].get("label"),
            "frame_no": frame.frame_no,
            "uplink_end": frame.uplink_end,
            "registered_at": frame.registered_at,
            "clock_now": t,
            "status": frame.status,
            "resolved_at": frame.resolved_at,
            "windows": [frame.windows[w].to_dict() for w in (1, 2)],
            "relays": [self._relay_dict(r) for r in frame.relays],
            "relayed_gateway_ids": relay_gw_ids,
            "relay_gateway_eligibility_now": gateway_views,
            "downlink": frame.downlink.to_dict() if frame.downlink else None,
            "unacked_code": frame.unacked_code,
            "unacked_reason": frame.unacked_reason,
            "events": frame.events,
        }

    def list_frames(self, status: Optional[str] = None) -> list[dict[str, Any]]:
        frames = [self.frame_dict(f) for f in self.frames.values()]
        frames.sort(key=lambda d: (d["registered_at"], d["meter_id"], d["frame_no"]))
        if status:
            frames = [d for d in frames if d["status"] == status]
        return frames

    def list_unacknowledged(self) -> list[dict[str, Any]]:
        return [self.frame_dict(f) for f in self.frames.values() if f.status == "unacknowledged"]

    def list_downlinks(self) -> list[dict[str, Any]]:
        out = [f.downlink.to_dict() for f in self.frames.values() if f.downlink]
        out.sort(key=lambda d: (d["send_second"], d["ack_id"]))
        return out

    def gateway_list(self) -> list[dict[str, Any]]:
        return [self.gateways[gid].availability(self.clock) for gid in sorted(self.gateways)]

    def meter_list(self) -> list[dict[str, str]]:
        return list(self.meters.values())

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "clock": self.clock,
                "meters": self.meter_list(),
                "gateways": self.gateway_list(),
                "frames": self.list_frames(),
                "downlinks": self.list_downlinks(),
                "unacknowledged": self.list_unacknowledged(),
                "events": list(self.events),
            }

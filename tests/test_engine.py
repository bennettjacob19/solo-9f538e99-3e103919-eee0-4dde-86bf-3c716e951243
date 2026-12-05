"""时序引擎规则测试（不依赖 HTTP；UDP 路径用真实回环 socket 验证）。"""

from __future__ import annotations

import json
import socket
import threading

import pytest

from app.config import GatewaySeed
from app.engine import DrillError, SimulationEngine
from app.udp import FakeDownlinkSender, UdpDownlinkSender

METERS = [
    {"meter_id": "M1", "label": "1号水表"},
    {"meter_id": "M2", "label": "2号水表"},
]


def seeds() -> list[GatewaySeed]:
    return [
        GatewaySeed("GW1", "gw1", "127.0.0.1", 17001, 0, 0),
        GatewaySeed("GW2", "gw2", "127.0.0.1", 17002, 0, 0),
    ]


def make_engine(sender=None) -> tuple[SimulationEngine, FakeDownlinkSender]:
    fake = sender or FakeDownlinkSender()
    return SimulationEngine(METERS, seeds(), fake), fake


def test_rx1_manual_send_picks_first_eligible_and_is_once_only():
    eng, fake = make_engine()
    eng.submit_relay("M1", 1, 0, "GW1")
    eng.submit_relay("M1", 1, 0, "GW2")
    eng.tick()  # t=1 RX1 open

    dl = eng.send_ack("M1", 1)
    assert dl.gateway_id == "GW1"  # 字典序首个合格
    assert dl.window == 1 and dl.send_second == 1
    assert len(fake.sent) == 1
    assert fake.sent[0]["payload"]["ack_id"] == dl.ack_id

    with pytest.raises(DrillError) as ei:
        eng.send_ack("M1", 1)
    assert ei.value.status_code == 409
    assert ei.value.code == "FRAME_ALREADY_ACKED"


def test_second_window_auto_send_after_wait_and_cooldown_cross_meter():
    eng, fake = make_engine()
    eng.update_gateway_config("GW1", earliest_second=0, cooldown_seconds=2)
    eng.update_gateway_config("GW2", earliest_second=2, cooldown_seconds=0)

    eng.register_frame("M1", 201, 0)
    eng.register_frame("M2", 202, 0)
    eng.submit_relay("M1", 201, 0, "GW1")
    eng.submit_relay("M1", 201, 0, "GW2")
    eng.submit_relay("M2", 202, 0, "GW1")

    eng.tick()  # t=1
    dl1 = eng.send_ack("M1", 201)  # GW2 earliest=2 blocked -> GW1
    assert dl1.gateway_id == "GW1"
    eng.wait_window("M2", 202)
    eng.submit_relay("M2", 202, 0, "GW2")  # t=1 timely relay

    eng.tick()  # t=2 RX2 for M2
    f202 = eng.frames[("M2", 202)]
    assert f202.status == "acked"
    assert f202.downlink.gateway_id == "GW2"
    assert f202.downlink.window == 2 and f202.downlink.send_second == 2
    # GW1 冷却到 3，确实在候选被挡明细里
    ev = [e for e in f202.events if e["kind"] == "downlink_sent"][0]
    assert any(b["gateway_id"] == "GW1" and any("COOLDOWN" in x for x in b["blocks"])
               for b in ev["blocked_candidates"])
    # 两条 UDP 指令分别发往两个目标
    targets = {(s["host"], s["port"], s["payload"]["meter_id"]) for s in fake.sent}
    assert ("127.0.0.1", 17001, "M1") in targets
    assert ("127.0.0.1", 17002, "M2") in targets


def test_miss_both_windows_no_relay_records_reason():
    eng, _ = make_engine()
    eng.register_frame("M2", 302, 0)
    eng.tick()  # t=1 RX1
    eng.wait_window("M2", 302)
    eng.tick()  # t=2 RX2 -> unacked NO_RELAY

    f = eng.frames[("M2", 302)]
    assert f.status == "unacknowledged"
    assert f.unacked_code == "NO_RELAY"
    assert f.downlink is None
    assert f.windows[2].state == "missed"
    reason = eng.frame_dict(f)["unacked_reason"]
    assert reason["rx2_second"] == 2


def test_blocked_by_earliest_second_reason_detail():
    eng, _ = make_engine()
    eng.update_gateway_config("GW2", earliest_second=5, cooldown_seconds=0)
    eng.submit_relay("M1", 301, 0, "GW2")
    eng.tick()  # t=1
    with pytest.raises(DrillError) as ei:
        eng.send_ack("M1", 301)
    assert ei.value.code == "NO_ELIGIBLE_GATEWAY"
    blocked = ei.value.details["blocked_gateways"]
    assert blocked[0]["gateway_id"] == "GW2"
    assert any("NOT_STARTED" in b for b in blocked[0]["blocks"])

    eng.tick()  # t=2 -> auto unacked
    f = eng.frames[("M1", 301)]
    assert f.status == "unacknowledged" and f.unacked_code == "NO_ELIGIBLE_GATEWAY"


def test_late_relay_after_terminal_does_not_reopen_window():
    eng, fake = make_engine()
    eng.register_frame("M2", 302, 0)
    eng.tick()
    eng.tick()  # unacked at t=2
    assert eng.frames[("M2", 302)].status == "unacknowledged"

    frame, relay = eng.submit_relay("M2", 302, 0, "GW1")
    assert relay.late is True and relay.usable is False
    assert frame.status == "unacknowledged"

    eng.tick()  # t=3
    assert fake.sent == []
    assert eng.frames[("M2", 302)].downlink is None


def test_window_anchored_to_uplink_end_not_clock():
    eng, _ = make_engine()
    eng.clock = 3  # 模拟已经推进过
    frame = eng.register_frame("M1", 401, 10)
    assert frame.windows[1].open_second == 11
    assert frame.windows[2].open_second == 12
    eng.tick()  # clock 4，尚未到窗
    assert frame.windows[1].state == "scheduled"


def test_unknown_meter_and_gateway_rejected():
    eng, _ = make_engine()
    with pytest.raises(DrillError) as ei:
        eng.submit_relay("M9", 1, 0, "GW1")
    assert ei.value.status_code == 404 and ei.value.code == "UNKNOWN_METER"
    with pytest.raises(DrillError) as ei:
        eng.submit_relay("M1", 1, 0, "GW9")
    assert ei.value.code == "UNKNOWN_GATEWAY"


def test_uplink_end_mismatch_rejected():
    eng, _ = make_engine()
    eng.submit_relay("M1", 1, 0, "GW1")
    with pytest.raises(DrillError) as ei:
        eng.submit_relay("M1", 1, 5, "GW2")
    assert ei.value.code == "UPLINK_END_MISMATCH"


def test_real_udp_sender_loopback_delivers_command():
    # 起一个真实 UDP 接收 socket 模拟网关，验证引擎经 UdpDownlinkSender 发出的数据报。
    sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sink.bind(("127.0.0.1", 0))
    sink.settimeout(5)
    port = sink.getsockname()[1]
    try:
        seeds = [
            GatewaySeed("GW1", "gw1", "127.0.0.1", port, 0, 0),
            GatewaySeed("GW2", "gw2", "127.0.0.1", 17999, 0, 0),
        ]
        eng = SimulationEngine(METERS, seeds, UdpDownlinkSender())
        eng.submit_relay("M1", 500, 0, "GW1")
        eng.tick()
        dl = eng.send_ack("M1", 500)
        assert dl.gateway_id == "GW1"

        data, addr = sink.recvfrom(65535)
        cmd = json.loads(data.decode("utf-8"))
        assert cmd["kind"] == "downlink_ack_command"
        assert cmd["ack_id"] == dl.ack_id
        assert cmd["meter_id"] == "M1" and cmd["frame_no"] == 500
        assert addr[0] == "127.0.0.1"
    finally:
        sink.close()


def test_reset_restores_seed_config_and_clears():
    eng, fake = make_engine()
    eng.update_gateway_config("GW1", earliest_second=0, cooldown_seconds=9)
    eng.submit_relay("M1", 1, 0, "GW1")
    eng.tick()
    dl = eng.send_ack("M1", 1)
    assert dl.gateway_id == "GW1"
    eng.reset()
    assert eng.clock == 0 and eng.frames == {}
    # reset 自身会留一条 sim_reset 标记事件，除此之外不应有业务事件
    assert all(e["kind"] == "sim_reset" for e in eng.events)
    gw1 = eng.gateways["GW1"]
    assert gw1.earliest_second == 0 and gw1.cooldown_seconds == 0
    assert gw1.last_send_at is None and gw1.send_count == 0
    # 重置后旧的 UDP 桩记录仍在（发送器由外部持有），但引擎运行态已清
    assert len(fake.sent) == 1

"""FastAPI 路由层测试：/docs、OpenAPI、错误信封、HTTP 全流程、实收日志读取。"""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.config import GatewaySeed
from app.engine import SimulationEngine
from app.main import create_app
from app.udp import FakeDownlinkSender


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setattr("app.config.RECEIPT_LOG_DIR", str(tmp_path))
    seeds = [
        GatewaySeed("GW1", "gw1", "127.0.0.1", 17001, 0, 0),
        GatewaySeed("GW2", "gw2", "127.0.0.1", 17002, 0, 0),
    ]
    engine = SimulationEngine(
        [{"meter_id": "M1", "label": "1号水表"}, {"meter_id": "M2", "label": "2号水表"}],
        seeds,
        FakeDownlinkSender(),
    )
    app = create_app(engine)
    with TestClient(app) as c:
        yield c, engine, tmp_path


def test_docs_and_openapi_available(client):
    c, _, _ = client
    r = c.get("/docs")
    assert r.status_code == 200 and b"swagger" in r.content.lower()
    spec = c.get("/openapi.json").json()
    paths = set(spec["paths"])
    for required in [
        "/sim/tick",
        "/sim/reset",
        "/gateways/{gateway_id}/config",
        "/relays",
        "/frames/{meter_id}/{frame_no}/send",
        "/frames/{meter_id}/{frame_no}/wait",
        "/frames/{meter_id}/{frame_no}",
        "/frames/{meter_id}/{frame_no}/unacked-reason",
        "/gateways/{gateway_id}/receipts",
        "/unacknowledged",
    ]:
        assert required in paths, required


def test_http_duplicate_relay_and_once_only(client):
    c, engine, _ = client
    assert c.get("/healthz").json()["status"] == "ok"

    r = c.post("/sim/reset")
    assert r.status_code == 200 and r.json()["clock"] == 0

    r = c.put("/gateways/GW1/config", json={"earliest_second": 0, "cooldown_seconds": 0})
    assert r.status_code == 200 and r.json()["gateway"]["eligible_now"] is True
    r = c.put("/gateways/GW2/config", json={"cooldown_seconds": 3})
    assert r.status_code == 200 and r.json()["gateway"]["cooldown_seconds"] == 3

    r = c.post("/frames", json={"meter_id": "M1", "frame_no": 101, "uplink_end": 0})
    assert r.status_code == 200
    r = c.post("/relays", json={"meter_id": "M1", "frame_no": 101, "uplink_end": 0, "gateway_id": "GW1"})
    assert r.status_code == 200 and r.json()["relay"]["usable"] is True
    r = c.post("/relays", json={"meter_id": "M1", "frame_no": 101, "uplink_end": 0, "gateway_id": "GW2"})
    assert r.status_code == 200

    r = c.post("/sim/tick")
    assert r.status_code == 200 and r.json()["clock"] == 1

    r = c.post("/frames/M1/101/send", json={})
    assert r.status_code == 200
    dl = r.json()["downlink"]
    assert dl["gateway_id"] == "GW1" and dl["window"] == 1

    r = c.post("/frames/M1/101/send", json={})
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "FRAME_ALREADY_ACKED"
    assert err["details"]["downlink"]["ack_id"] == dl["ack_id"]

    r = c.get("/frames/M1/101")
    frame = r.json()["frame"]
    assert frame["status"] == "acked"
    assert set(frame["relayed_gateway_ids"]) == {"GW1", "GW2"}

    # 未知表/网关 → 404 错误信封
    r = c.post("/relays", json={"meter_id": "M9", "frame_no": 1, "uplink_end": 0, "gateway_id": "GW1"})
    assert r.status_code == 404 and r.json()["error"]["code"] == "UNKNOWN_METER"

    # 参数校验 → 422
    r = c.post("/frames", json={"meter_id": "M1", "frame_no": 0, "uplink_end": 0})
    assert r.status_code == 422


def test_receipts_endpoint_reads_udp_sim_jsonl(client, tmp_path=None):
    c, _, tmp = client
    log = tmp / "gw1_received.jsonl"
    record = {
        "seq": 1,
        "gateway_id": "GW1",
        "command": {"kind": "downlink_ack_command", "ack_id": "ACK-X-1-0001", "frame_no": 1},
    }
    log.write_text(json.dumps(record, ensure_ascii=False) + "\n", encoding="utf-8")
    r = c.get("/gateways/GW1/receipts")
    assert r.status_code == 200
    body = r.json()
    assert body["log_exists"] is True and body["count"] == 1
    assert body["receipts"][0]["command"]["ack_id"] == "ACK-X-1-0001"

    r = c.get("/gateways/GW9/receipts")
    assert r.status_code == 404 and r.json()["error"]["code"] == "UNKNOWN_GATEWAY"


def test_rx2_auto_miss_reason_via_http(client):
    c, _, _ = client
    c.post("/sim/reset")
    c.post("/frames", json={"meter_id": "M2", "frame_no": 302, "uplink_end": 0})
    c.post("/sim/tick")  # t=1
    c.post("/frames/M2/302/wait", json={"window": 1})
    r = c.post("/sim/tick")  # t=2 -> NO_RELAY
    assert r.status_code == 200
    r = c.get("/frames/M2/302/unacked-reason")
    assert r.status_code == 200
    assert r.json()["code"] == "NO_RELAY"
    r = c.get("/unacknowledged")
    assert r.json()["count"] == 1

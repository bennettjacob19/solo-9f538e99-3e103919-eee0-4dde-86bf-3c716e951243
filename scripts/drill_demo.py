#!/usr/bin/env python3
"""两个规定实测场景的可复现驱动脚本（仅用标准库）。

场景：
  duplicate  —— 两台网关转报同一帧：验证重复转报只产生一条确认，且只落到被选网关的 UDP 接收端；
  contention —— 两台表争用网关：M1 在 RX1 用 GW1，GW1 冷却跨表约束 M2 的 RX2，
                M2 改由“第 2 秒起可发且已转报”的 GW2 在 RX2 发出；
  miss       —— 错过两窗记未确认（NO_RELAY / NO_ELIGIBLE_GATEWAY 及原因），
                以及终结后的迟到转报不能另开窗口；另演示按帧锚定的未来窗口。

脚本通过 HTTP 操作运行中的 FastAPI（默认 http://127.0.0.1:8000），
并直接读取两个 UDP 接收端落盘的 JSONL 实收记录做交叉核对。

用法：
    python scripts/drill_demo.py all --base http://127.0.0.1:8000 --data-dir data \
        --report docs/drill-result.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

PASS = "✅ PASS"
FAIL = "❌ FAIL"

# 本驱动进程启动时刻：read_receipts 只采纳此后（留 2s 时钟余量）由 UDP 接收端
# 落盘的记录，避免 JSONL 追加历史或跨轮重复 ack_id 造成误判。
RUN_START_TS = time.time()


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    def call(
        self, method: str, path: str, body: dict[str, Any] | None = None
    ) -> tuple[int, dict[str, Any]]:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"raw": raw}
            return exc.code, payload

    def get(self, path: str) -> tuple[int, dict[str, Any]]:
        return self.call("GET", path)

    def post(self, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        return self.call("POST", path, body or {})

    def put(self, path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return self.call("PUT", path, body)


class Reporter:
    def __init__(self, name: str) -> None:
        self.name = name
        self.steps: list[dict[str, Any]] = []
        self.checks: list[dict[str, Any]] = []

    def step(self, title: str, method: str, path: str, status: Any, resp: Any = None) -> None:
        self.steps.append(
            {"title": title, "request": f"{method} {path}", "http_status": status, "response": resp}
        )
        print(f"\n── {title}\n   {method} {path} → HTTP {status}")
        if isinstance(resp, dict):
            compact = json.dumps(resp, ensure_ascii=False)
            print("   " + (compact[:1200] + (" …" if len(compact) > 1200 else "")))

    def check(self, name: str, ok: bool, evidence: Any = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "evidence": evidence})
        print(f"   {PASS if ok else FAIL} {name}" + (f" | {evidence}" if evidence else ""))
        return bool(ok)

    def summary(self) -> dict[str, Any]:
        failed = [c for c in self.checks if not c["ok"]]
        return {
            "scenario": self.name,
            "ok": not failed,
            "checks_total": len(self.checks),
            "checks_passed": len(self.checks) - len(failed),
            "checks_failed": len(failed),
            "checks": self.checks,
            "steps": self.steps,
        }


def read_receipts(data_dir: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for gateway, filename in (("GW1", "gw1_received.jsonl"), ("GW2", "gw2_received.jsonl")):
        path = data_dir / filename
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if float(rec.get("recv_wall_ts") or 0) < RUN_START_TS - 2:
                continue
            rec["_file"] = filename
            rec["_gateway"] = gateway
            records.append(rec)
    return records


def receipts_for_ack(receipts: list[dict[str, Any]], ack_id: str) -> list[dict[str, Any]]:
    return [r for r in receipts if (r.get("command") or {}).get("ack_id") == ack_id]


def receipts_for_frame(receipts: list[dict[str, Any]], meter: str, frame: int) -> list[dict[str, Any]]:
    out = []
    for r in receipts:
        cmd = r.get("command") or {}
        if cmd.get("meter_id") == meter and cmd.get("frame_no") == frame:
            out.append(r)
    return out


def wait_for_server(client: Client, timeout_s: float = 30.0) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            status, _ = client.get("/healthz")
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.5)
    raise RuntimeError(f"FastAPI 服务在 {timeout_s}s 内不可用: {last}")


# --------------------------------------------------------------------------- 场景 1
def scenario_duplicate(client: Client, data_dir: Path) -> dict[str, Any]:
    r = Reporter("duplicate-relay：两网关转报同一帧")
    r.step("重置演练状态", "POST", "/sim/reset", *client.post("/sim/reset"))

    s, resp = client.put("/gateways/GW1/config", {"earliest_second": 0, "cooldown_seconds": 0})
    r.step("配置 GW1：第 0 秒起可发、冷却 0", "PUT", "/gateways/GW1/config", s, resp)
    s, resp = client.put("/gateways/GW2/config", {"earliest_second": 0, "cooldown_seconds": 0})
    r.step("配置 GW2：第 0 秒起可发、冷却 0", "PUT", "/gateways/GW2/config", s, resp)

    s, resp = client.post("/frames", {"meter_id": "M1", "frame_no": 101, "uplink_end": 0})
    r.step("登记 M1#101，上行结束秒 t0=0（RX1=1, RX2=2）", "POST", "/frames", s, resp)
    r.check("帧登记成功", s == 200 and resp["frame"]["windows"][0]["open_second"] == 1)

    s, resp = client.post(
        "/relays", {"meter_id": "M1", "frame_no": 101, "uplink_end": 0, "gateway_id": "GW1"}
    )
    r.step("GW1 转报 M1#101", "POST", "/relays", s, resp)
    r.check("GW1 转报受理且可用", s == 200 and resp["relay"]["usable"] is True)

    s, resp = client.post(
        "/relays", {"meter_id": "M1", "frame_no": 101, "uplink_end": 0, "gateway_id": "GW2"}
    )
    r.step("GW2 转报 M1#101（同一帧的第二份转报）", "POST", "/relays", s, resp)
    r.check("GW2 转报受理且可用", s == 200 and resp["relay"]["usable"] is True)

    s, detail = client.get("/frames/M1/101")
    r.step("按帧查询：窗口/转报网关", "GET", "/frames/M1/101", s, detail)
    relayed = sorted(detail["frame"]["relayed_gateway_ids"])
    r.check("该帧同时有 GW1、GW2 两份转报", relayed == ["GW1", "GW2"], str(relayed))
    r.check("两份转报均标记 usable", all(x["usable"] for x in detail["frame"]["relays"]))

    s, tick = client.post("/sim/tick")
    r.step("推进到第 1 秒（RX1 开窗）", "POST", "/sim/tick", s, tick)
    kinds = [e["kind"] for e in tick["events"]]
    r.check("第 1 秒产生 RX1 window_open", "window_open" in kinds, str(kinds))

    s, resp = client.post("/frames/M1/101/send", {})
    r.step("RX1 手动发送（不指定网关，自动选字典序首个合格者）", "POST", "/frames/M1/101/send", s, resp)
    dl = resp.get("downlink", {})
    r.check("确认发送成功（HTTP 200）", s == 200, f"status={s}")
    r.check("只产生一条确认且走 RX1", dl.get("window") == 1 and dl.get("decision") == "manual_rx1")
    r.check("两台都合格时确定性选择 GW1", dl.get("gateway_id") == "GW1", dl.get("gateway_id"))
    ack_id = dl.get("ack_id", "")

    s, dup = client.post("/frames/M1/101/send", {})
    r.step("同一帧重复发送（必须拒绝）", "POST", "/frames/M1/101/send", s, dup)
    r.check("重复发送返回 409 FRAME_ALREADY_ACKED",
            s == 409 and dup["error"]["code"] == "FRAME_ALREADY_ACKED",
            f"status={s} code={dup.get('error', {}).get('code')}")

    s, tick2 = client.post("/sim/tick")
    r.step("推进到第 2 秒（帧已确认，不应再发）", "POST", "/sim/tick", s, tick2)
    r.check("第 2 秒没有新的 downlink_sent 事件",
            all(e["kind"] != "downlink_sent" for e in tick2["events"]),
            str([e["kind"] for e in tick2["events"]]))

    receipts = read_receipts(data_dir)
    hits = receipts_for_ack(receipts, ack_id)
    r.step("读取两个 UDP 接收端 JSONL，按 ack_id 核对实收", "FS", str(data_dir), 0,
           {"receipt_files": sorted({r["_file"] for r in receipts}), "hits": len(hits)})
    r.check("UDP 实收恰好 1 条该 ack 的指令", len(hits) == 1, f"hits={len(hits)}")
    r.check("实收方是 GW1 的 UDP 接收端", len(hits) == 1 and hits[0]["_gateway"] == "GW1",
            str([h["_gateway"] for h in hits]))
    cmd = hits[0]["command"] if hits else {}
    r.check("实收指令内容含表号/帧号/窗口/秒",
            cmd.get("meter_id") == "M1" and cmd.get("frame_no") == 101
            and cmd.get("window") == 1 and cmd.get("virtual_send_second") == 1,
            json.dumps(cmd, ensure_ascii=False)[:300])
    gw2_frame = receipts_for_frame(receipts, "M1", 101)
    r.check("GW2 接收端没有收到 M1#101 的确认（只选一个网关下发）",
            all(r["_gateway"] != "GW2" for r in gw2_frame),
            f"GW2 receipts for frame={[r['_gateway'] for r in gw2_frame]}")
    return r.summary()


# --------------------------------------------------------------------------- 场景 2
def scenario_contention(client: Client, data_dir: Path) -> dict[str, Any]:
    r = Reporter("contention：两表争用网关 + 冷却跨表约束 + RX2 切换")
    r.step("重置演练状态", "POST", "/sim/reset", *client.post("/sim/reset"))

    s, resp = client.put("/gateways/GW1/config", {"earliest_second": 0, "cooldown_seconds": 2})
    r.step("GW1：第 0 秒可发，发完冷却 2 秒", "PUT", "/gateways/GW1/config", s, resp)
    s, resp = client.put("/gateways/GW2/config", {"earliest_second": 2, "cooldown_seconds": 0})
    r.step("GW2：第 2 秒起才可发，冷却 0", "PUT", "/gateways/GW2/config", s, resp)

    client.post("/frames", {"meter_id": "M1", "frame_no": 201, "uplink_end": 0})
    client.post("/frames", {"meter_id": "M2", "frame_no": 202, "uplink_end": 0})
    r.step("登记 M1#201 与 M2#202，均 t0=0（RX1=1 / RX2=2）", "POST", "/frames×2", 200, {})

    for gid in ("GW1", "GW2"):
        s, resp = client.post(
            "/relays", {"meter_id": "M1", "frame_no": 201, "uplink_end": 0, "gateway_id": gid}
        )
        r.step(f"M1#201 由 {gid} 转报", "POST", "/relays", s, resp)
    s, resp = client.post(
        "/relays", {"meter_id": "M2", "frame_no": 202, "uplink_end": 0, "gateway_id": "GW1"}
    )
    r.step("M2#202 先只由 GW1 转报（争用伏笔）", "POST", "/relays", s, resp)

    s, tick = client.post("/sim/tick")
    r.step("推进到第 1 秒：两帧 RX1 同时开窗", "POST", "/sim/tick", s, tick)
    opens = [e for e in tick["events"] if e["kind"] == "window_open"]
    r.check("M1/M2 的 RX1 均开窗",
            {(e["meter_id"], e["frame_no"]) for e in opens} == {("M1", 201), ("M2", 202)},
            str([(e["meter_id"], e["frame_no"]) for e in opens]))

    s, resp = client.post("/frames/M1/201/send", {})
    r.step("M1#201 在 RX1 自动发送", "POST", "/frames/M1/201/send", s, resp)
    dl1 = resp.get("downlink", {})
    r.check("M1#201 经 GW1 在第 1 秒 RX1 发出",
            s == 200 and dl1.get("gateway_id") == "GW1" and dl1.get("send_second") == 1,
            f"status={s} gw={dl1.get('gateway_id')} t={dl1.get('send_second')}")
    ack1 = dl1.get("ack_id", "")

    s, resp = client.post("/frames/M2/202/wait", {"window": 1})
    r.step("M2#202 在 RX1 选择等待（把 GW1 留给先到的 M1 决策）", "POST", "/frames/M2/202/wait", s, resp)
    r.check("M2 RX1 记录为 waited", s == 200 and resp["window"]["state"] == "waited")

    s, resp = client.post(
        "/relays", {"meter_id": "M2", "frame_no": 202, "uplink_end": 0, "gateway_id": "GW2"}
    )
    r.step("第 1 秒补提交 M2#202 的 GW2 转报（RX2 前的及时转报）", "POST", "/relays", s, resp)
    r.check("该转报在窗口内、usable=true",
            s == 200 and resp["relay"]["usable"] is True and resp["relay"]["relay_at"] == 1)

    s, gws = client.get("/gateways")
    gw1_view = next(g for g in gws["gateways"] if g["gateway_id"] == "GW1")
    r.step("查询网关当前资格（此时时钟仍为 1）", "GET", "/gateways", s, gws)
    r.check("GW1 第 1 秒发完后 cooldown_until=3",
            gw1_view["last_send_at"] == 1 and gw1_view["cooldown_until"] == 3,
            f"last={gw1_view['last_send_at']} until={gw1_view['cooldown_until']}")

    s, tick = client.post("/sim/tick")
    r.step("推进到第 2 秒：M2#202 的 RX2 自动裁决", "POST", "/sim/tick", s, tick)
    sent_events = [e for e in tick["events"] if e["kind"] == "downlink_sent"]
    r.check("RX2 自动发出 1 条确认", len(sent_events) == 1, str([(e["meter_id"], e["frame_no"]) for e in sent_events]))
    ev202 = next((e for e in sent_events if e.get("frame_no") == 202), {})
    r.check("M2#202 改由 GW2 发出（GW1 冷却中被挡）",
            ev202.get("gateway_id") == "GW2" and ev202.get("window") == 2,
            f"event={json.dumps(ev202, ensure_ascii=False)[:500]}")
    blocked_gw1 = any(
        b.get("gateway_id") == "GW1" and any("COOLDOWN" in x for x in b.get("blocks", []))
        for b in ev202.get("blocked_candidates", [])
    )
    r.check("裁决留痕显示 GW1 因 COOLDOWN 被挡（冷却约束其他表）", blocked_gw1,
            json.dumps(ev202.get("blocked_candidates"), ensure_ascii=False))
    ack2 = ev202.get("ack_id", "")

    s, detail = client.get("/frames/M2/202")
    r.step("按帧查 M2#202 终态", "GET", "/frames/M2/202", s, detail)
    f202 = detail["frame"]
    r.check("M2#202 状态 acked、RX2、GW2、第 2 秒",
            f202["status"] == "acked" and f202["downlink"]["gateway_id"] == "GW2"
            and f202["downlink"]["window"] == 2 and f202["downlink"]["send_second"] == 2)
    rx1 = next(w for w in f202["windows"] if w["window"] == 1)
    rx2 = next(w for w in f202["windows"] if w["window"] == 2)
    r.check("窗口轨迹：RX1=waited，RX2=sent(GW2)",
            rx1["state"] == "waited" and rx2["state"] == "sent" and rx2["gateway_id"] == "GW2",
            f"rx1={rx1['state']} rx2={rx2['state']}/{rx2.get('gateway_id')}")

    s, gws = client.get("/gateways")
    gw1_view = next(g for g in gws["gateways"] if g["gateway_id"] == "GW1")
    gw2_view = next(g for g in gws["gateways"] if g["gateway_id"] == "GW2")
    r.check("第 2 秒时 GW1 仍在冷却（eligible_now=false），GW2 已到起发秒且空闲",
            gw1_view["eligible_now"] is False and gw2_view["eligible_now"] is True,
            f"GW1 blocks={gw1_view['block_reasons']}；GW2 blocks={gw2_view['block_reasons']}")

    receipts = read_receipts(data_dir)
    h1 = receipts_for_ack(receipts, ack1)
    h2 = receipts_for_ack(receipts, ack2)
    r.step("交叉核对两个 UDP 接收端实收", "FS", str(data_dir), 0,
           {"ack1_hits": len(h1), "ack2_hits": len(h2)})
    r.check("M1#201 的 ack1 由 GW1 接收端实收", len(h1) == 1 and h1[0]["_gateway"] == "GW1",
            str([h["_gateway"] for h in h1]))
    r.check("M2#202 的 ack2 由 GW2 接收端实收", len(h2) == 1 and h2[0]["_gateway"] == "GW2",
            str([h["_gateway"] for h in h2]))
    m2_frames = receipts_for_frame(receipts, "M2", 202)
    r.check("GW1 接收端没有收到 M2#202（冷却期未被选用）",
            all(x["_gateway"] != "GW1" for x in m2_frames),
            str([x["_gateway"] for x in m2_frames]))
    return r.summary()


# --------------------------------------------------------------------------- 场景 3
def scenario_miss(client: Client, data_dir: Path) -> dict[str, Any]:
    r = Reporter("miss-late：错过两窗未确认 + 原因查询 + 迟到转报无效")
    r.step("重置演练状态", "POST", "/sim/reset", *client.post("/sim/reset"))

    s, resp = client.put("/gateways/GW1/config", {"earliest_second": 0, "cooldown_seconds": 2})
    r.step("GW1：第 0 秒可发、冷却 2 秒", "PUT", "/gateways/GW1/config", s, resp)
    s, resp = client.put("/gateways/GW2/config", {"earliest_second": 5, "cooldown_seconds": 0})
    r.step("GW2：第 5 秒起才可发（窗口内一直 NOT_STARTED）", "PUT", "/gateways/GW2/config", s, resp)

    client.post("/frames", {"meter_id": "M1", "frame_no": 301, "uplink_end": 0})
    s, resp = client.post(
        "/relays", {"meter_id": "M1", "frame_no": 301, "uplink_end": 0, "gateway_id": "GW2"}
    )
    r.step("M1#301 只由 GW2 转报（但 GW2 第 5 秒才能发）", "POST", "/relays", s, resp)
    client.post("/frames", {"meter_id": "M2", "frame_no": 302, "uplink_end": 0})
    r.step("M2#302 登记但没有任何网关转报", "POST", "/frames", 200, {})

    s, _ = client.post("/sim/tick")
    r.step("推进到第 1 秒（RX1）", "POST", "/sim/tick", s, {})

    s, resp = client.post("/frames/M1/301/send", {})
    r.step("RX1 尝试自动发送 M1#301 → 应无合格网关", "POST", "/frames/M1/301/send", s, resp)
    r.check("自动发送被 409 NO_ELIGIBLE_GATEWAY 拒绝",
            s == 409 and resp["error"]["code"] == "NO_ELIGIBLE_GATEWAY",
            f"status={s} code={resp.get('error', {}).get('code')}")
    blocked = resp.get("error", {}).get("details", {}).get("blocked_gateways", [])
    r.check("拒绝明细指出 GW2 NOT_STARTED（第 5 秒起）",
            any(b.get("gateway_id") == "GW2" and any("NOT_STARTED" in x for x in b.get("blocks", []))
                for b in blocked),
            json.dumps(blocked, ensure_ascii=False)[:400])

    s, resp = client.post("/frames/M1/301/send", {"gateway_id": "GW2"})
    r.step("显式指定 GW2 发送 → 仍被时间条件拒绝", "POST", "/frames/M1/301/send", s, resp)
    r.check("显式指定不合格网关返回 409 GATEWAY_NOT_ELIGIBLE",
            s == 409 and resp["error"]["code"] == "GATEWAY_NOT_ELIGIBLE",
            f"status={s} code={resp.get('error', {}).get('code')}")

    s, resp = client.post("/frames/M2/302/wait", {"window": 1})
    r.step("M2#302 在 RX1 记录等待", "POST", "/frames/M2/302/wait", s, resp)

    s, tick = client.post("/sim/tick")
    r.step("推进到第 2 秒（RX2 自动裁决）", "POST", "/sim/tick", s, tick)
    unacked_events = [e for e in tick["events"] if e["kind"] == "frame_unacknowledged"]
    r.check("两帧都产生 frame_unacknowledged",
            {(e["meter_id"], e["frame_no"], e["code"]) for e in unacked_events}
            == {("M1", 301, "NO_ELIGIBLE_GATEWAY"), ("M2", 302, "NO_RELAY")},
            str([(e["meter_id"], e["frame_no"], e["code"]) for e in unacked_events]))

    s, reason301 = client.get("/frames/M1/301/unacked-reason")
    r.step("按帧查 M1#301 未确认原因", "GET", "/frames/M1/301/unacked-reason", s, reason301)
    r.check("M1#301 原因码 NO_ELIGIBLE_GATEWAY 且含 GW2 起发限制",
            reason301["code"] == "NO_ELIGIBLE_GATEWAY"
            and any("NOT_STARTED" in x for b in reason301["reason"]["blocked_gateways"]
                    for x in b.get("blocks", [])),
            reason301.get("code"))

    s, reason302 = client.get("/frames/M2/302/unacked-reason")
    r.step("按帧查 M2#302 未确认原因", "GET", "/frames/M2/302/unacked-reason", s, reason302)
    r.check("M2#302 原因码 NO_RELAY", reason302["code"] == "NO_RELAY", reason302.get("code"))

    s, listing = client.get("/unacknowledged")
    r.step("汇总查询未确认列表", "GET", "/unacknowledged", s, listing)
    ids = {(f["meter_id"], f["frame_no"]) for f in listing["frames"]}
    r.check("未确认列表包含 301/302 两帧", ids == {("M1", 301), ("M2", 302)}, str(ids))

    # 此刻时钟=2，M2#302 已在 RX2 终结；再补一份 GW1 转报 → 必须判迟到且不开窗。
    s, resp = client.post(
        "/relays", {"meter_id": "M2", "frame_no": 302, "uplink_end": 0, "gateway_id": "GW1"}
    )
    r.step("RX2 结束后为已未确认的 M2#302 补 GW1 转报（迟到转报）", "POST", "/relays", s, resp)
    relay = resp.get("relay", {})
    r.check("迟到转报被留痕但 late=true / usable=false",
            s == 200 and relay.get("late") is True and relay.get("usable") is False,
            relay.get("note"))
    r.check("帧仍为 unacknowledged 且没有 downlink",
            resp["frame"]["status"] == "unacknowledged" and resp["frame"]["downlink"] is None)

    s, tick3 = client.post("/sim/tick")
    r.step("再推进到第 3 秒，确认迟到转报没有触发任何补发", "POST", "/sim/tick", s, tick3)
    r.check("第 3 秒无 downlink_sent",
            all(e["kind"] != "downlink_sent" for e in tick3["events"]),
            str([e["kind"] for e in tick3["events"]]))
    s, detail = client.get("/frames/M2/302")
    r.check("M2#302 依旧未确认、无确认指令",
            detail["frame"]["status"] == "unacknowledged" and detail["frame"]["downlink"] is None)

    # 未来上行结束秒的帧：窗口必须按 t0 独立锚定，与当前时钟无关。
    s, resp = client.post("/frames", {"meter_id": "M1", "frame_no": 401, "uplink_end": 10})
    r.step("登记未来帧 M1#401，t0=10", "POST", "/frames", s, resp)
    wins = {w["window"]: w["open_second"] for w in resp["frame"]["windows"]}
    r.check("窗口按上行结束秒锚定：RX1=11、RX2=12（当前时钟 3）",
            wins == {1: 11, 2: 12}, str(wins))

    receipts = read_receipts(data_dir)
    stray = receipts_for_frame(receipts, "M2", 302) + receipts_for_frame(receipts, "M1", 301)
    r.check("未确认帧在两个 UDP 接收端都没有任何确认指令", len(stray) == 0,
            f"stray={[(x['_gateway'], (x.get('command') or {}).get('frame_no')) for x in stray]}")
    return r.summary()


SCENARIOS = {
    "duplicate": scenario_duplicate,
    "contention": scenario_contention,
    "miss": scenario_miss,
}


def main() -> int:
    ap = argparse.ArgumentParser(description="Class A 下行时序演练实测驱动")
    ap.add_argument("scenario", choices=[*SCENARIOS, "all"], help="要运行的场景")
    ap.add_argument("--base", default="http://127.0.0.1:8000", help="FastAPI 基址")
    ap.add_argument("--data-dir", default="data", help="UDP 接收端 JSONL 所在目录")
    ap.add_argument("--report", default="", help="把结构化结果写入该 JSON 文件")
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    client = Client(args.base)
    wait_for_server(client)
    print(f"已连接 {args.base}；实收日志目录 {data_dir.resolve()}")

    names = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    reports = []
    all_ok = True
    for name in names:
        print("\n" + "=" * 78)
        print(f"场景：{name}")
        print("=" * 78)
        try:
            report = SCENARIOS[name](client, data_dir)
        except Exception as exc:  # noqa: BLE001
            print(f"场景执行异常: {type(exc).__name__}: {exc}")
            report = {"scenario": name, "ok": False, "exception": repr(exc), "checks": []}
        reports.append(report)
        all_ok = all_ok and bool(report.get("ok"))
        print(f"\n场景 {name} 结果：{report.get('checks_passed', 0)}/"
              f"{report.get('checks_total', 0)} 检查通过 → {'OK' if report.get('ok') else 'FAILED'}")

    if args.report:
        Path(args.report).parent.mkdir(parents=True, exist_ok=True)
        Path(args.report).write_text(
            json.dumps({"run_wall_ts": time.time(), "base": args.base, "reports": reports},
                       ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"\n结构化报告已写入 {args.report}")

    print("\n" + ("全部场景通过 ✅" if all_ok else "存在失败检查 ❌"))
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())

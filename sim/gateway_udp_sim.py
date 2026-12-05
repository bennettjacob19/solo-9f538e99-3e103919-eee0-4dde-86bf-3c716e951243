#!/usr/bin/env python3
"""UDP 网关接收端模拟器（每个网关一个进程）。

职责只有一件事：在指定 UDP 端口上接收 FastAPI 演练服务器发来的
``downlink_ack_command`` JSON 数据报，把“实收指令”逐条追加写入 JSONL 日志，
并在标准输出打印一行，便于 ``docker logs`` / 终端观察。

用法（Docker Compose 中由 compose 的 command 调用）：

    python sim/gateway_udp_sim.py --id GW1 --host 0.0.0.0 --port 17001 \
        --log /data/gw1_received.jsonl

本机直跑：

    python sim/gateway_udp_sim.py --id GW1 --port 17001 \
        --log data/gw1_received.jsonl
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import socket
import sys
import time
from pathlib import Path
from typing import Any


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="LoRaWAN Class A 演练：UDP 网关接收端模拟器")
    p.add_argument("--id", required=True, help="网关 ID，如 GW1 / GW2")
    p.add_argument("--host", default="0.0.0.0", help="绑定地址，默认 0.0.0.0")
    p.add_argument("--port", type=int, required=True, help="UDP 监听端口")
    p.add_argument("--log", required=True, help="实收记录 JSONL 追加路径")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind((args.host, args.port))
    except OSError as exc:
        print(f"[gw-sim {args.id}] 绑定 {args.host}:{args.port} 失败: {exc}", file=sys.stderr)
        return 2

    print(
        f"[gw-sim {args.id}] UDP 接收端已监听 {args.host}:{args.port}；"
        f"实收确认指令将追加到 {log_path}",
        flush=True,
    )

    seq = 0
    try:
        while True:
            data, addr = sock.recvfrom(65535)
            seq += 1
            text = data.decode("utf-8", errors="replace")
            command: dict[str, Any] | None = None
            try:
                command = json.loads(text)
            except json.JSONDecodeError:
                command = None

            record = {
                "seq": seq,
                "gateway_id": args.id,
                "recv_wall_ts": time.time(),
                "recv_iso": _dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                "from": {"ip": addr[0], "port": addr[1]},
                "bytes": len(data),
                "command": command,
                "raw_text": text if command is None else None,
            }
            with log_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")

            if command is not None and command.get("kind") == "downlink_ack_command":
                print(
                    f"[gw-sim {args.id}] 实收 ACK #{seq}: ack_id={command.get('ack_id')} "
                    f"meter={command.get('meter_id')} frame={command.get('frame_no')} "
                    f"window={command.get('window_name')} send_second={command.get('virtual_send_second')} "
                    f"decision={command.get('decision')} from={addr[0]}:{addr[1]}",
                    flush=True,
                )
            else:
                print(f"[gw-sim {args.id}] 实收数据报 #{seq}（非确认指令或无法解析）: {text[:160]}", flush=True)
    except KeyboardInterrupt:
        print(f"\n[gw-sim {args.id}] 收到中断，退出（共记录 {seq} 条）", flush=True)
        return 0
    finally:
        sock.close()


if __name__ == "__main__":
    raise SystemExit(main())

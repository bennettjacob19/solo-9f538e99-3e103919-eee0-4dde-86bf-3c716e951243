"""UDP 下行确认指令发送器。

演练中 FastAPI（扮演网络服务器/时序裁决者）把“确认指令”以 JSON 数据报
通过 UDP 发给两个独立的网关模拟接收端；接收端只负责记录实收内容。
"""

from __future__ import annotations

import json
import socket
import threading
from typing import Any, Protocol


class DownlinkSender(Protocol):
    def send_json(self, host: str, port: int, payload: dict[str, Any]) -> int: ...


class UdpDownlinkSender:
    """真实 UDP 发送器（一个共享 socket，发送加锁）。"""

    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._lock = threading.Lock()

    def send_json(self, host: str, port: int, payload: dict[str, Any]) -> int:
        data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with self._lock:
            self._sock.sendto(data, (host, int(port)))
        return len(data)

    def close(self) -> None:
        try:
            self._sock.close()
        except OSError:
            pass


class FakeDownlinkSender:
    """测试用发送器：只记录调用，不碰网络。"""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send_json(self, host: str, port: int, payload: dict[str, Any]) -> int:
        record = {"host": host, "port": int(port), "payload": payload}
        self.sent.append(record)
        return len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    def close(self) -> None:  # pragma: no cover - 测试桩
        return None

"""环境配置与预置资源（两台表、两台网关）。

网关的 UDP 目标地址由环境变量注入：
- 本机直跑：默认 127.0.0.1:17001 / 17002，对应两个 ``sim/gateway_udp_sim.py`` 接收端；
- Docker Compose：``GW1_UDP_HOST=gw1``、``GW2_UDP_HOST=gw2``，走 compose 内网服务名。

每台网关的“从第几秒可发 / 发完冷却多久”是演练时可通过 API 随时修改的运行参数，
这里的环境变量只作为启动初始值。
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class GatewaySeed:
    gateway_id: str
    label: str
    udp_host: str
    udp_port: int
    earliest_second: int
    cooldown_seconds: int


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def gateway_seeds() -> list[GatewaySeed]:
    """返回预置的两台网关。"""
    return [
        GatewaySeed(
            gateway_id="GW1",
            label=os.environ.get("GW1_LABEL", "1号网关（UDP 接收端 GW1）"),
            udp_host=os.environ.get("GW1_UDP_HOST", "127.0.0.1"),
            udp_port=_env_int("GW1_UDP_PORT", 17001),
            earliest_second=_env_int("GW1_EARLIEST_SECOND", 0),
            cooldown_seconds=_env_int("GW1_COOLDOWN_SECONDS", 0),
        ),
        GatewaySeed(
            gateway_id="GW2",
            label=os.environ.get("GW2_LABEL", "2号网关（UDP 接收端 GW2）"),
            udp_host=os.environ.get("GW2_UDP_HOST", "127.0.0.1"),
            udp_port=_env_int("GW2_UDP_PORT", 17002),
            earliest_second=_env_int("GW2_EARLIEST_SECOND", 0),
            cooldown_seconds=_env_int("GW2_COOLDOWN_SECONDS", 0),
        ),
    ]


# 预置的两台电池抄表终端（表）。
METER_SEEDS: list[dict[str, str]] = [
    {
        "meter_id": "M1",
        "label": "1号水表",
        "location": "北区 1 单元",
        "note": "电池供电抄表终端，LoRaWAN Class A，上行结束后只开 RX1/RX2 两个短窗",
    },
    {
        "meter_id": "M2",
        "label": "2号水表",
        "location": "南区 2 单元",
        "note": "电池供电抄表终端，LoRaWAN Class A，上行结束后只开 RX1/RX2 两个短窗",
    },
]

# 两个 UDP 网关接收端落盘的实收记录目录（compose 中挂到 /data）。
RECEIPT_LOG_DIR = os.environ.get("RECEIPT_LOG_DIR", "data")


def receipt_log_path(gateway_id: str) -> str:
    """网关 ID -> 该 UDP 接收端的 JSONL 实收记录路径。"""
    return os.path.join(RECEIPT_LOG_DIR, f"{gateway_id.lower()}_received.jsonl")

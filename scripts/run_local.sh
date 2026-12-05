#!/usr/bin/env bash
# 本机（无 Docker 时的等价拓扑）启动：两个 UDP 网关接收端 + FastAPI。
# 用法：bash scripts/run_local.sh
# 环境变量 PYTHON 可指定解释器（默认 .venv/bin/python，其次 python3）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p data

if [[ -x "$ROOT/.venv/bin/python" ]]; then
  PY="$ROOT/.venv/bin/python"
else
  PY="${PYTHON:-python3}"
fi
echo "[run_local] 使用解释器: $PY"

# 清掉旧的实收日志，保证本次核对干净（仅删本演练的两个 JSONL）。
: > data/gw1_received.jsonl
: > data/gw2_received.jsonl

cleanup() {
  echo
  echo "[run_local] 停止所有子进程..."
  kill "${SIM1_PID:-}" "${SIM2_PID:-}" "${UVI_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

GW1_UDP_HOST=127.0.0.1 GW1_UDP_PORT=17001 \
  "$PY" sim/gateway_udp_sim.py --id GW1 --host 127.0.0.1 --port 17001 \
  --log data/gw1_received.jsonl &
SIM1_PID=$!

GW2_UDP_HOST=127.0.0.1 GW2_UDP_PORT=17002 \
  "$PY" sim/gateway_udp_sim.py --id GW2 --host 127.0.0.1 --port 17002 \
  --log data/gw2_received.jsonl &
SIM2_PID=$!

# 等 UDP 端口起来
for i in $(seq 1 20); do
  if "$PY" - <<'PYCHECK'
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
try:
    s.bind(("127.0.0.1", 17001)); s.bind(("127.0.0.1", 17002))
except OSError:
    raise SystemExit(0)
else:
    raise SystemExit(1)
finally:
    s.close()
PYCHECK
  then break; fi
  sleep 0.2
done

RECEIPT_LOG_DIR=data \
GW1_UDP_HOST=127.0.0.1 GW1_UDP_PORT=17001 \
GW2_UDP_HOST=127.0.0.1 GW2_UDP_PORT=17002 \
  "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
UVI_PID=$!

echo "[run_local] FastAPI: http://127.0.0.1:8000/docs"
echo "[run_local] UDP 网关: 127.0.0.1:17001 (GW1) / 127.0.0.1:17002 (GW2)"
echo "[run_local] 实收日志: data/gw1_received.jsonl / data/gw2_received.jsonl"
echo "[run_local] 另开终端运行: $PY scripts/drill_demo.py all"
wait "$UVI_PID"

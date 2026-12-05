FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制应用与 UDP 网关模拟器
COPY app ./app
COPY sim ./sim
COPY scripts ./scripts

EXPOSE 8000

# 默认启动 FastAPI 演练服务器；docker-compose 中两个 gw 服务会覆盖 command
# 运行 sim/gateway_udp_sim.py 作为独立 UDP 接收端。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

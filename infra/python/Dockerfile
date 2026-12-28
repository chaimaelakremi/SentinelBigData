FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir numpy==2.1.3 confluent-kafka==2.6.1 cassandra-driver==3.29.2 \
    fastapi==0.115.6 "uvicorn[standard]==0.34.0" prometheus-client==0.21.1 pytest==8.3.4 httpx==0.28.1 pyyaml==6.0.2

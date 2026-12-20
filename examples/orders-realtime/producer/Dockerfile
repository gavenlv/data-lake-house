# 生产环境请把基础镜像固定到 digest，例如：
#   FROM python:3.12-slim-bookworm@sha256:<digest>
# 并在 CI 中用 Artifact Analysis / Trivy 扫描后推送到 Artifact Registry。
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin producer
COPY --chown=10001:10001 order_event_producer.py ./
USER 10001

ENTRYPOINT ["python", "/app/order_event_producer.py"]

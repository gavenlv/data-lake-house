#!/usr/bin/env bash
# 一次性初始化：BigLake Iceberg REST catalog、ClickHouse 读写账号密码、批处理代码发布。
# 由 `make bootstrap` 调用；幂等，可重复执行。
set -euo pipefail

PROJECT_ID="${PROJECT_ID:?PROJECT_ID is required}"
REGION="${REGION:-asia-east1}"
BUCKET="${BUCKET:?BUCKET is required}"
CATALOG_ID="${CATALOG_ID:-lakehouse}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
CLICKHOUSE_SECRET="${CLICKHOUSE_SECRET:-lakehouse-${ENVIRONMENT}-clickhouse-password}"
CLICKHOUSE_READER_SECRET="${CLICKHOUSE_READER_SECRET:-lakehouse-${ENVIRONMENT}-clickhouse-reader-password}"
PIPELINES_DIR="${PIPELINES_DIR:-pipelines}"

echo "==> [1/4] BigLake Iceberg REST catalog: ${CATALOG_ID}"
ERR_FILE="$(mktemp)"
if ! gcloud biglake iceberg catalogs create "${CATALOG_ID}" \
  --project "${PROJECT_ID}" \
  --catalog-type biglake \
  --default-location "gs://${BUCKET}/lakehouse" \
  --credential-mode vended-credentials 2>"${ERR_FILE}"; then
  if grep -qi "already exists" "${ERR_FILE}"; then
    echo "    catalog already exists, skipping"
  else
    cat "${ERR_FILE}" >&2
    rm -f "${ERR_FILE}"
    exit 1
  fi
fi
rm -f "${ERR_FILE}"

ensure_secret_version() {
  local secret_id="$1"
  echo "==> ClickHouse credential secret: ${secret_id}"
  if ! gcloud secrets versions access latest --secret "${secret_id}" \
    --project "${PROJECT_ID}" >/dev/null 2>&1; then
    python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
      gcloud secrets versions add "${secret_id}" --project "${PROJECT_ID}" --data-file=-
    echo "    generated a new random password version"
  else
    echo "    secret already has a version, skipping"
  fi
}

echo "==> [2/4] ClickHouse credentials"
ensure_secret_version "${CLICKHOUSE_SECRET}"
ensure_secret_version "${CLICKHOUSE_READER_SECRET}"

echo "==> [3/4] Publish batch pipelines to gs://${BUCKET}/pipelines/"
gcloud storage cp "${PIPELINES_DIR}/batch/bronze_to_iceberg.py" \
  "gs://${BUCKET}/pipelines/bronze_to_iceberg.py"
gcloud storage cp "${PIPELINES_DIR}/batch/iceberg_maintenance.py" \
  "gs://${BUCKET}/pipelines/iceberg_maintenance.py"

echo "==> [4/4] Done. Next: make pin-images (once) && make helm-install && make ddl"

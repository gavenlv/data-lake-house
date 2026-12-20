#!/usr/bin/env bash
# 一次性初始化：BigLake Iceberg REST catalog、ClickHouse 密码、批处理代码发布。
# 由 `make bootstrap` 调用。
set -euo pipefail

PROJECT_ID="${PROJECT_ID:?PROJECT_ID is required}"
REGION="${REGION:-asia-east1}"
BUCKET="${BUCKET:?BUCKET is required}"
CATALOG_ID="${CATALOG_ID:-lakehouse}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
CLICKHOUSE_SECRET="${CLICKHOUSE_SECRET:-lakehouse-${ENVIRONMENT}-clickhouse-password}"
PIPELINES_DIR="${PIPELINES_DIR:-pipelines}"

echo "==> [1/3] BigLake Iceberg REST catalog: ${CATALOG_ID}"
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

echo "==> [2/3] ClickHouse password secret: ${CLICKHOUSE_SECRET}"
if ! gcloud secrets versions access latest --secret "${CLICKHOUSE_SECRET}" \
  --project "${PROJECT_ID}" >/dev/null 2>&1; then
  python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
    gcloud secrets versions add "${CLICKHOUSE_SECRET}" --project "${PROJECT_ID}" --data-file=-
  echo "    generated a new random password version"
else
  echo "    secret already has a version, skipping"
fi

echo "==> [3/3] Publish batch pipeline to gs://${BUCKET}/pipelines/"
gcloud storage cp "${PIPELINES_DIR}/batch/bronze_to_iceberg.py" \
  "gs://${BUCKET}/pipelines/bronze_to_iceberg.py"

echo "Bootstrap done."

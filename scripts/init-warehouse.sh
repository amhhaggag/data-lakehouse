#!/bin/sh
# Registers the mc alias and creates the Iceberg warehouse in MinIO AIStor.
# Idempotent: safe to re-run.
set -e

ALIAS=local
ENDPOINT=http://minio:9000

echo "==> Waiting for MinIO AIStor to accept connections..."
i=0
until mc alias set "$ALIAS" "$ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  i=$((i+1))
  if [ "$i" -ge 60 ]; then
    echo "ERROR: MinIO did not become ready in time." >&2
    exit 1
  fi
  sleep 2
done
echo "==> Alias '$ALIAS' -> $ENDPOINT registered."

mc ready "$ALIAS" || true

echo "==> Ensuring warehouse '$WAREHOUSE' exists..."
if mc table warehouse info "$ALIAS" "$WAREHOUSE" >/dev/null 2>&1; then
  echo "    Warehouse '$WAREHOUSE' already exists."
else
  mc table warehouse create "$ALIAS" "$WAREHOUSE"
  echo "    Warehouse '$WAREHOUSE' created."
fi

echo "==> Current warehouses:"
mc table warehouse ls "$ALIAS" || true

echo "==> Init complete."

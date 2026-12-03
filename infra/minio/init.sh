#!/bin/sh
# Create the four zone buckets and turn on server-side encryption (SSE-S3 with MinIO's KMS key).
set -eu
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
for b in raw staging quarantine reports; do
  mc mb --ignore-existing "local/$b"
  mc encrypt set sse-s3 "local/$b"
  mc anonymous set none "local/$b"
done
mc encrypt info local/raw
echo "minio buckets ready"

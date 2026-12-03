#!/bin/sh
# Mirror the four zone buckets to /backup/minio (backup) or back from it (restore).
set -eu
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for b in raw staging quarantine reports; do
  if [ "$1" = "backup" ]; then
    mkdir -p "/backup/minio/$b"
    mc mirror --quiet --overwrite "local/$b" "/backup/minio/$b"
  else
    mc mb --ignore-existing "local/$b" >/dev/null
    mc encrypt set sse-s3 "local/$b" >/dev/null
    mc mirror --quiet --overwrite "/backup/minio/$b" "local/$b"
  fi
done
echo "object storage $1 done"

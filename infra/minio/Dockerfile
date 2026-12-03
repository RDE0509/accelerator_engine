# MinIO server + mc client built from the official upstream source (github.com/minio/minio, github.com/minio/mc).
# MinIO no longer publishes free prebuilt container images; building from a pinned release tag keeps the
# supply chain to upstream source + official golang/alpine base images. To use a prebuilt image your
# organisation trusts instead, see docs/runbook.md ("Object storage image").
ARG GO_VERSION=1.24
FROM golang:${GO_VERSION}-alpine AS build
# Pin release tags from https://github.com/minio/minio/tags and https://github.com/minio/mc/tags
ARG MINIO_RELEASE=RELEASE.2025-04-22T22-12-26Z
ARG MC_RELEASE=RELEASE.2025-04-16T18-13-26Z
RUN apk add --no-cache git
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio /src/minio \
 && cd /src/minio && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/minio .
RUN git clone --depth 1 --branch "${MC_RELEASE}" https://github.com/minio/mc /src/mc \
 && cd /src/mc && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/mc .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates curl && adduser -D -u 10002 minio
# /data must exist and belong to the non-root user: Docker copies this ownership into a new named volume.
# Without it the volume is root-owned and MinIO fails with "Unable to initialize backend: file access denied".
RUN mkdir -p /data && chown minio:minio /data
COPY --from=build /out/minio /out/mc /usr/local/bin/
USER minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]

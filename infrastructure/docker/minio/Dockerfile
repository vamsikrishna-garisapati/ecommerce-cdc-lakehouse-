# Local MinIO server image built from a pinned community source tag.
# Upstream no longer publishes anonymous community Docker images (source-only).
# Pin: github.com/minio/minio @ RELEASE.2025-09-07T16-13-09Z

# Digests recorded 2026-12-01 from docker.io/library.
ARG GOLANG_IMAGE=golang:1.24-alpine@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191
ARG RUNTIME_IMAGE=alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

FROM ${GOLANG_IMAGE} AS build
ARG MINIO_REF=RELEASE.2025-09-07T16-13-09Z
RUN apk add --no-cache git ca-certificates
WORKDIR /src
RUN git clone --depth 1 --branch "${MINIO_REF}" https://github.com/minio/minio.git . \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/minio .

FROM ${RUNTIME_IMAGE}
RUN apk add --no-cache ca-certificates curl \
    && adduser -D -u 1000 -h /home/minio minio \
    && mkdir -p /data \
    && chown -R minio:minio /data
COPY --from=build /out/minio /usr/bin/minio
USER minio
EXPOSE 9000 9001
VOLUME ["/data"]
ENTRYPOINT ["/usr/bin/minio"]
CMD ["server", "/data", "--address", ":9000", "--console-address", ":9001"]

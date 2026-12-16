# MinIO ngừng phát hành image trên Docker Hub/Quay và đã archive repo -> build từ mã nguồn GitHub chính thức,
# ghim tag release cuối. Một image chứa cả server (minio) và client (mc): dùng cho service minio và minio-init.
FROM golang:1.25-bookworm AS build
ENV CGO_ENABLED=0 GOBIN=/out GOPROXY=https://proxy.golang.org/
RUN go install github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z \
 && go install github.com/minio/mc@RELEASE.2025-08-13T08-35-41Z

FROM debian:bookworm-slim
COPY --from=build /out/minio /out/mc /usr/local/bin/
ENTRYPOINT ["minio"]

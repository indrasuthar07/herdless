ARG GO_VERSION=1.27.5
FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS go-1.26.12
FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS go-1.27.5

FROM go-${GO_VERSION} AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY internal/demo/ ./internal/demo/
COPY cmd/ ./cmd/
RUN --mount=type=cache,target=/root/.cache/go-build \
    go build -mod=readonly -trimpath -buildvcs=false -ldflags="-s -w" \
    -o /out/ ./cmd/api ./cmd/migrate ./cmd/seed

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS runtime
WORKDIR /app
COPY --chmod=0444 migrations/*.sql ./migrations/
RUN chmod 0555 migrations
USER 65532:65532

# Only the one-shot setup job gets the database write tools.
FROM runtime AS setup
COPY --from=build /out/migrate /out/seed ./
ENTRYPOINT ["/bin/sh", "-ec", "./migrate && exec ./seed"]

FROM runtime AS api
COPY --from=build /out/api ./
EXPOSE 8080
HEALTHCHECK --interval=2s --timeout=2s --start-period=5s --retries=3 \
    CMD ["wget", "-q", "-T", "1", "-O", "/dev/null", "http://127.0.0.1:9091/readyz"]
ENTRYPOINT ["/app/api"]

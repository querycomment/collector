# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOBIN=/usr/local/bin \
    go install go.opentelemetry.io/collector/cmd/builder@v0.153.0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=$TARGETOS GOARCH=$TARGETARCH CGO_ENABLED=0 \
    /usr/local/bin/builder --config builder-config.yaml
RUN mkdir -p /runtime/querycommentcol/filelog /runtime/querycommentcol/storage

FROM gcr.io/distroless/base-debian12:nonroot
COPY --from=build /src/dist/querycommentcol /querycommentcol
COPY --from=build --chown=65532:65532 /runtime/querycommentcol /var/lib/querycommentcol
COPY config /etc/querycommentcol
COPY LICENSE NOTICE /licenses/querycomment/
USER nonroot:nonroot
EXPOSE 13133
ENTRYPOINT ["/querycommentcol"]
CMD ["--config", "/etc/querycommentcol/postgresql.yaml"]

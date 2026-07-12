FROM golang:1.25-bookworm AS build

WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go run go.opentelemetry.io/collector/cmd/builder@v0.153.0 --config builder-config.yaml

FROM gcr.io/distroless/base-debian12:nonroot
COPY --from=build /src/dist/querycommentcol /querycommentcol
COPY config /etc/querycommentcol
USER nonroot:nonroot
EXPOSE 13133
ENTRYPOINT ["/querycommentcol"]
CMD ["--config", "/etc/querycommentcol/postgresql.yaml"]

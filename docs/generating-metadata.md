# Generating Metadata

Generated receiver files come from each receiver's `metadata.yaml`. Do not edit generated files by hand.

Use the same OpenTelemetry Collector version as `OTEL_VERSION` in the root `Makefile`.

```bash
OTEL_VERSION=0.153.0
TMP_DIR="$(mktemp -d)"

git clone --filter=blob:none --depth 1 --branch "v${OTEL_VERSION}" \
  https://github.com/open-telemetry/opentelemetry-collector.git \
  "${TMP_DIR}"

(cd "${TMP_DIR}/cmd/mdatagen" && go build -o "/tmp/mdatagen-v${OTEL_VERSION}" .)

(cd receiver/mysqlreceiver && "/tmp/mdatagen-v${OTEL_VERSION}" metadata.yaml)
(cd receiver/postgresqlreceiver && "/tmp/mdatagen-v${OTEL_VERSION}" metadata.yaml)
(cd receiver/sqlserverreceiver && "/tmp/mdatagen-v${OTEL_VERSION}" metadata.yaml)

go test ./...
make validate
git diff --check
```

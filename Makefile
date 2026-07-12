OTEL_VERSION := 0.153.0

.PHONY: build test validate clean

build:
	go run go.opentelemetry.io/collector/cmd/builder@v$(OTEL_VERSION) --config builder-config.yaml

test:
	go test ./...

validate: build
	PG_HOST=localhost PG_USER=querycomment PG_PASSWORD=test PG_DATABASE=app QC_DATABASE_NAME=postgres-test QC_INGEST_TOKEN=test QC_QUERY_METRICS_ENABLED=true ./dist/querycommentcol validate --config config/postgresql.yaml
	MYSQL_HOST=localhost MYSQL_USER=querycomment MYSQL_PASSWORD=test MYSQL_DATABASE=app QC_DATABASE_NAME=mysql-test QC_INGEST_TOKEN=test QC_QUERY_METRICS_ENABLED=true ./dist/querycommentcol validate --config config/mysql.yaml
	SQLSERVER_DATASOURCE='sqlserver://querycomment:test@localhost:1433?database=app&encrypt=true' QC_DATABASE_NAME=sqlserver-test QC_INGEST_TOKEN=test QC_QUERY_METRICS_ENABLED=true ./dist/querycommentcol validate --config config/sqlserver.yaml

clean:
	rm -rf dist

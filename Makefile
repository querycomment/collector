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
	@set -eu; \
	qc_validate_dir=$$(mktemp -d "$${TMPDIR:-/tmp}/querycommentcol-config-validate.XXXXXX"); \
	trap 'rm -rf -- "$$qc_validate_dir"' EXIT; \
	mkdir -p \
		"$$qc_validate_dir/storage/mysql" \
		"$$qc_validate_dir/storage/postgresql" \
		"$$qc_validate_dir/storage/sqlserver" \
		"$$qc_validate_dir/logs/mysql" \
		"$$qc_validate_dir/logs/postgresql" \
		"$$qc_validate_dir/logs/sqlserver"; \
	touch \
		"$$qc_validate_dir/logs/mysql/error.log" \
		"$$qc_validate_dir/logs/mysql/general.log" \
		"$$qc_validate_dir/logs/mysql/slow.log" \
		"$$qc_validate_dir/logs/mysql/slow-short.log" \
		"$$qc_validate_dir/logs/postgresql/postgresql.log" \
		"$$qc_validate_dir/logs/sqlserver/errorlog"; \
	QC_FILELOG_STORAGE_DIR="$$qc_validate_dir/storage/mysql" \
		MYSQL_ERROR_LOG_PATH="$$qc_validate_dir/logs/mysql/error.log" \
		MYSQL_GENERAL_LOG_PATH="$$qc_validate_dir/logs/mysql/general.log" \
		MYSQL_SLOW_LOG_PATH="$$qc_validate_dir/logs/mysql/slow.log" \
		MYSQL_SLOW_SHORT_LOG_PATH="$$qc_validate_dir/logs/mysql/slow-short.log" \
		QC_DATABASE_NAME=mysql-logs-test QC_INGEST_TOKEN=test \
		./dist/querycommentcol validate --config config/mysql-logs.yaml; \
	QC_FILELOG_STORAGE_DIR="$$qc_validate_dir/storage/postgresql" \
		POSTGRES_LOG_GLOB="$$qc_validate_dir/logs/postgresql/*.log" \
		QC_DATABASE_NAME=postgresql-logs-test QC_INGEST_TOKEN=test \
		./dist/querycommentcol validate --config config/postgresql-logs.yaml; \
	QC_FILELOG_STORAGE_DIR="$$qc_validate_dir/storage/sqlserver" \
		SQLSERVER_ERROR_LOG_PATH="$$qc_validate_dir/logs/sqlserver/errorlog" \
		QC_DATABASE_NAME=sqlserver-logs-test QC_INGEST_TOKEN=test \
		./dist/querycommentcol validate --config config/sqlserver-logs.yaml

clean:
	rm -rf dist

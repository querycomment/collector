// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/template"
)

//go:embed templates/queryMetrics.tmpl
var sqlServerStatementsQueryTemplate string

var sqlServerStatementsQueryTmpl = template.Must(
	template.New("sqlServerStatementsQuery").Option("missingkey=error").Parse(sqlServerStatementsQueryTemplate),
)

var sqlServerStatementFields = []string{
	"execution_count",
	"total_worker_time",
	"total_physical_reads",
	"total_logical_writes",
	"total_logical_reads",
	"total_clr_time",
	"total_elapsed_time",
	"total_rows",
	"total_dop",
	"total_grant_kb",
	"total_used_grant_kb",
	"total_ideal_grant_kb",
	"total_reserved_threads",
	"total_used_threads",
	"total_columnstore_segment_reads",
	"total_columnstore_segment_skips",
	"total_spills",
}

type sqlServerStatementQuery struct {
	text                string
	fields              []string
	executions, elapsed int
}

func sqlServerQueryStatsColumns(ctx context.Context, db *sql.DB) (map[string]struct{}, error) {
	rows, err := db.QueryContext(ctx, "/* qc-agent */ SELECT TOP 0 * FROM sys.dm_exec_query_stats")
	if err != nil {
		return nil, fmt.Errorf("inspect SQL Server query metrics columns: %w", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("inspect SQL Server query metrics columns: %w", err)
	}
	available := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		available[strings.ToLower(column)] = struct{}{}
	}
	return available, nil
}

func newSQLServerStatementQuery(available map[string]struct{}, azureSQL bool) (sqlServerStatementQuery, error) {
	fields := make([]string, 0, len(sqlServerStatementFields))
	for _, field := range sqlServerStatementFields {
		if _, ok := available[field]; ok {
			fields = append(fields, field)
		}
	}
	statementQuery := sqlServerStatementQuery{
		fields:     fields,
		executions: slices.Index(fields, "execution_count"),
		elapsed:    slices.Index(fields, "total_elapsed_time"),
	}
	if statementQuery.executions < 0 || statementQuery.elapsed < 0 {
		return sqlServerStatementQuery{}, errors.New("sys.dm_exec_query_stats is missing execution_count or total_elapsed_time")
	}
	params := struct {
		AzureSQL bool
		Fields   []string
	}{AzureSQL: azureSQL, Fields: fields}
	var query strings.Builder
	if err := sqlServerStatementsQueryTmpl.Execute(&query, params); err != nil {
		return sqlServerStatementQuery{}, fmt.Errorf("execute SQL Server statement query template: %w", err)
	}
	statementQuery.text = query.String()
	return statementQuery, nil
}

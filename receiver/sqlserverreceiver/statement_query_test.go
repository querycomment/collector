// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQLServerQueryUsesDatadogPlanAttributeLookup(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), false)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(query.text, "/* qc-agent */\nWITH"))
	require.Contains(t, query.text, "SELECT value")
	require.Contains(t, query.text, "FROM sys.dm_exec_plan_attributes(qs.plan_handle)")
	require.NotContains(t, query.text, "OUTER APPLY")
}

func TestSQLServerQuerySelectsEveryAvailableDatadogField(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	for _, field := range sqlServerStatementFields {
		require.Contains(t, query.text, "qs."+field)
		require.Contains(t, query.text, "SUM("+field+") AS "+field)
		require.Contains(t, query.text, "candidates."+field)
	}
	require.NotContains(t, query.text, "last_elapsed_time_ms")
}

func TestSQLServerQueryResolvesTextOnlyForCandidates(t *testing.T) {
	for name, databaseScoped := range map[string]bool{"azure": true, "sqlserver": false} {
		t.Run(name, func(t *testing.T) {
			query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), databaseScoped)
			require.NoError(t, err)
			text := query.text

			limitAt := strings.Index(text, "TOP (@candidate_limit)")
			require.GreaterOrEqual(t, limitAt, 0)
			require.Equal(t, 1, strings.Count(text, "dm_exec_sql_text"))
			require.Greater(t, strings.Index(text, "dm_exec_sql_text"), limitAt)
			require.Greater(t, strings.Index(text, "SUBSTRING"), limitAt)

			// Everything before the candidate stage stays free of statement text.
			aggregation := text[:strings.Index(text, "candidates AS (")]
			require.NotContains(t, aggregation, "statement_text")
			require.NotContains(t, aggregation, "dm_exec_sql_text")
			require.NotContains(t, aggregation, "SUBSTRING")
			require.NotContains(t, aggregation, "database_name")
		})
	}
}

func TestSQLServerQueryAppliesLookbackAfterAggregation(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	firstStage := query.text[:strings.Index(query.text, "qstats_grouped")]
	require.NotContains(t, firstStage, "@lookback_seconds")
	require.Contains(t, query.text,
		"HAVING MAX(last_completion_time) >= DATEADD(second, -@lookback_seconds, GETDATE())")
	require.Contains(t, query.text, "MAX(last_completion_time) AS last_completion_time")
	require.Equal(t, 2, strings.Count(query.text, "last_completion_time DESC"))
}

func TestSQLServerQueryAggregatesOneCoherentRepresentativeTuple(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), false)
	require.NoError(t, err)
	require.NotContains(t, query.text, "ROW_NUMBER()")
	require.NotContains(t, query.text, "representative_rank")
	require.Contains(t, query.text, "MAX(CONCAT(")
	require.Contains(t, query.text, "CONVERT(varchar(130), CONVERT(binary(64), plan_handle), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(130), CONVERT(binary(64), sql_handle), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(10), CONVERT(binary(4), statement_start_offset), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(10), CONVERT(binary(4), statement_end_offset), 1)")
	require.Contains(t, query.text, "MAX(last_execution_time) AS last_execution_time")
	require.Contains(t, query.text, "GROUP BY\n    query_hash,\n    query_plan_hash,\n    database_id,")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 1, 130)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 131, 130)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 261, 10)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 271, 10)")
	require.NotContains(t, query.text, "MAX(sql_handle)")
	require.NotContains(t, query.text, "MAX(statement_start_offset)")
	require.NotContains(t, query.text, "MAX(statement_end_offset)")
	// Each CTE is consumed exactly once (definition plus one reference), so SQL
	// Server does not need a second pass to recover the representative tuple.
	require.Equal(t, 2, strings.Count(query.text, "qstats_grouped"))
	require.Equal(t, 2, strings.Count(query.text, "qstats_source"))
}

func TestSQLServerQueryFiltersUnusableTextAfterResolution(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	require.Contains(t, query.text, "sql_text.encrypted = 0")
	require.Contains(t, query.text, "resolved.statement_text IS NOT NULL")
	require.Contains(t, query.text, "resolved.query_text_oversized = 1 OR LTRIM(RTRIM(resolved.statement_text)) <> N''")
	require.Contains(t, query.text, "statement_identity.prefix NOT LIKE N'%/* qc-agent */%'")
}

func TestSQLServerQueryBoundsTextAndKeepsNumericDatabaseIdentity(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), false)
	require.NoError(t, err)
	require.Contains(t, query.text, "candidates.database_id")
	require.Contains(t, query.text, "COALESCE(")
	require.Contains(t, query.text, "      0\n    ) AS database_id")
	require.NotContains(t, query.text, "      DB_ID()\n    ) AS database_id")
	require.Contains(t, query.text, "WHEN database_id = 0 THEN plan_handle")
	require.Contains(t, query.text, "statement_size.byte_count BETWEEN 0 AND @max_query_text_bytes")
	require.Contains(t, query.text, "statement_size.byte_count > @max_query_text_bytes")
	require.Contains(t, query.text, "DB_NAME(candidates.database_id)")
	require.Contains(t, query.text, "<unknown database ")
	require.NotContains(t, query.text, "COALESCE(DB_NAME(candidates.database_id), DB_NAME())")
}

func TestSQLServerQueryOmitsUnavailableFields(t *testing.T) {
	query, err := newSQLServerStatementQuery(map[string]struct{}{
		"execution_count":    {},
		"total_elapsed_time": {},
	}, true)
	require.NoError(t, err)
	require.Equal(t, []string{"execution_count", "total_elapsed_time"}, query.fields)
	require.NotContains(t, query.text, "qs.total_rows")
	require.NotContains(t, query.text, "CAST(0")
}

func TestSQLServerQueryRequiresCoreColumns(t *testing.T) {
	_, err := newSQLServerStatementQuery(map[string]struct{}{"total_rows": {}}, true)
	require.ErrorContains(t, err, "missing execution_count or total_elapsed_time")
}

func allSQLServerStatementColumns() map[string]struct{} {
	columns := make(map[string]struct{}, len(sqlServerStatementFields))
	for _, field := range sqlServerStatementFields {
		columns[field] = struct{}{}
	}
	return columns
}

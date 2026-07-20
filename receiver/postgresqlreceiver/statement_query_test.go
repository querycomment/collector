// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPostgresQueryFetchesAllCandidates(t *testing.T) {
	query := postgresStatementsQuery(postgresStatementCapabilitiesForServerVersion(160000))
	require.True(t, strings.HasPrefix(query, "/* qc-agent */\nSELECT"))
	require.NotContains(t, query, "LIMIT")
	require.NotContains(t, query, "ORDER BY")
	require.Contains(t, query, "pgss.dbid::bigint")
	require.Contains(t, query, "pgss.userid::bigint")
	require.Contains(t, query, "database.datname = pg_catalog.current_database()")
	require.NotContains(t, query, "pgss.query,\n")
	require.Contains(t, query, "ltrim(pgss.query) NOT LIKE '/* qc-agent */%'")
	require.Contains(t, query, "ltrim(pgss.query) NOT LIKE '/* otel-collector-ignore */%'")
	require.Contains(t, query, "ltrim(pgss.query) NOT LIKE '/* DDIGNORE */%'")
}

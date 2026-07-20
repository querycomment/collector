// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQLStatementsQueryTemplate(t *testing.T) {
	standard := mysqlStatementsQuery(mysqlStatementCapabilities{}, 25)
	require.True(t, strings.HasPrefix(standard, "/* qc-agent */\nSELECT"))
	require.Contains(t, standard, "OCTET_LENGTH(DIGEST_TEXT) <= 4096")
	require.Contains(t, standard, "OCTET_LENGTH(DIGEST_TEXT) > 4096")
	require.Contains(t, standard, "SUM_SORT_SCAN\nFROM performance_schema.events_statements_summary_by_digest")
	require.NotContains(t, standard, "QUANTILE_95")
	require.Contains(t, standard, "LIMIT 25")

	withOptionalColumns := mysqlStatementsQuery(mysqlStatementCapabilities{
		advancedDigestColumns: true,
		querySampleTextColumn: true,
	}, 25)
	require.True(t, strings.HasPrefix(withOptionalColumns, "/* qc-agent */\nSELECT"))
	require.Contains(t, withOptionalColumns, "SUM_SORT_SCAN,\n  ROUND(QUANTILE_95 / 1000000000, 3)")
	require.Contains(t, withOptionalColumns, "OCTET_LENGTH(QUERY_SAMPLE_TEXT) <= 4096")
	require.Contains(t, withOptionalColumns, "OCTET_LENGTH(QUERY_SAMPLE_TEXT) > 4096")
}

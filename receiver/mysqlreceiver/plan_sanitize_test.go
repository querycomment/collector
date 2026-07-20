// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"testing"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/stretchr/testify/require"
)

func TestSanitizeMySQLPlanRemovesLiteralValues(t *testing.T) {
	plan := `{"query_block":{"select_id":1,"table":{"table_name":"users","attached_condition":"users.password = 'secret-value'"}}}`
	sanitized, err := sanitizeMySQLPlan(plan, 1<<20, obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig))
	require.NoError(t, err)
	require.NotContains(t, sanitized, "secret-value")
	require.Contains(t, sanitized, "users")
}

func TestSanitizeMySQLPlanRedactsCompositeAndUnknownValues(t *testing.T) {
	plan := `{"query_plan":{"inputs":[{"table_name":"accounts","cost_info":{"query_cost":"12.5","future_literal":"future-secret"},"ranges":["'range-secret-low' <= customer_token <= 'range-secret-high'"],"sort_fields":["case when customer_token = 'sort-secret' then 0 else 1 end"],"nested":{"future_literal":"nested-secret"}}]}}`
	sanitized, err := sanitizeMySQLPlan(plan, 1<<20, obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig))
	require.NoError(t, err)

	for _, secret := range []string{
		"future-secret",
		"range-secret-low",
		"range-secret-high",
		"sort-secret",
		"nested-secret",
	} {
		require.NotContains(t, sanitized, secret)
	}
	require.Contains(t, sanitized, `"table_name":"accounts"`)
	require.Contains(t, sanitized, `"query_cost":"12.5"`)
}

func TestSanitizeMySQLPlanFailsClosed(t *testing.T) {
	obfuscator := obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig)
	_, err := sanitizeMySQLPlan(`{"attached_condition":"secret"}`, 4, obfuscator)
	require.Error(t, err)
	_, err = sanitizeMySQLPlan(`not-json`, 1<<20, obfuscator)
	require.Error(t, err)
	_, err = sanitizeMySQLPlan(`[]`, 1<<20, obfuscator)
	require.Error(t, err)
	_, err = sanitizeMySQLPlan(`{} {}`, 1<<20, obfuscator)
	require.Error(t, err)
	_, err = sanitizeMySQLPlan(`{"table_name":{"future_literal":"table-secret"}}`, 1<<20, obfuscator)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "table-secret")
}

func TestMySQLExplainVerb(t *testing.T) {
	for query, expected := range map[string]bool{
		"SELECT * FROM users":                   true,
		"/* app */ UPDATE users SET name = 'x'": true,
		"-- comment\nDELETE FROM users":         true,
		"WITH":                                  false,
		"SELECTED value":                        false,
		"CREATE TABLE users(id int)":            false,
	} {
		_, explainable := mysqlExplainVerb(query)
		require.Equal(t, expected, explainable)
	}
}

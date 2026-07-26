// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"testing"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/stretchr/testify/require"
)

func TestObfuscateMySQLPlanRemovesLiteralValues(t *testing.T) {
	plan := `{"query_block":{"select_id":1,"table":{"table_name":"users","attached_condition":"users.password = 'secret-value'"}}}`
	sanitized, err := obfuscateMySQLPlan(plan, 1<<20, obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig))
	require.NoError(t, err)
	require.NotContains(t, sanitized, "secret-value")
	require.Contains(t, sanitized, "users")
}

func TestObfuscateMySQLPlanRejectsInvalidInput(t *testing.T) {
	obfuscator := obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig)
	_, err := obfuscateMySQLPlan(`{"attached_condition":"secret"}`, 4, obfuscator)
	require.Error(t, err)
	_, err = obfuscateMySQLPlan(`not-json`, 1<<20, obfuscator)
	require.Error(t, err)
}

func TestCanExplainMySQLSample(t *testing.T) {
	obfuscator := obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig)
	for query, expected := range map[string]bool{
		"SELECT * FROM users":                          true,
		"/* app */ UPDATE users SET name = 'x'":        true,
		"WITH users AS (SELECT 1) SELECT * FROM users": true,
		"TABLE users":                   true,
		"-- comment\nDELETE FROM users": true,
		"SELECTED value":                false,
		"CREATE TABLE users(id int)":    false,
		"CALL rotate_secrets()":         false,
	} {
		t.Run(query, func(t *testing.T) {
			require.Equal(t, expected, canExplainMySQLSample(query, obfuscator))
		})
	}
}

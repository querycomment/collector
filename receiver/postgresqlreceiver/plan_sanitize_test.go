// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizePostgresPlanRemovesLiterals(t *testing.T) {
	plan := `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"users","Filter":"(password = 'secret-value'::text)"}}]`
	sanitized, err := sanitizePostgresPlan(plan, 1<<20, newPostgresPlanObfuscator())
	require.NoError(t, err)
	require.NotContains(t, sanitized, "secret-value")
	require.Contains(t, sanitized, "users")
}

func TestSanitizePostgresPlanRedactsSortAndGroupExpressions(t *testing.T) {
	plan := `[{"Plan":{"Node Type":"Aggregate","Group Key":["COALESCE(account_token, 'group-secret'::text)"],"Plans":[{"Node Type":"Sort","Sort Key":["CASE WHEN (account_token = 'sort-secret'::text) THEN 0 ELSE 1 END"],"Relation Name":"accounts"}]}}]`
	sanitized, err := sanitizePostgresPlan(plan, 1<<20, newPostgresPlanObfuscator())
	require.NoError(t, err)

	require.NotContains(t, sanitized, "group-secret")
	require.NotContains(t, sanitized, "sort-secret")
	require.Contains(t, sanitized, `"Group Key":["?"]`)
	require.Contains(t, sanitized, `"Sort Key":["?"]`)
	require.Contains(t, sanitized, `"Relation Name":"accounts"`)
}

func TestSanitizePostgresPlanDoesNotKeepCompositeSubtrees(t *testing.T) {
	plan := `[{"Plan":{"Node Type":"ModifyTable","Target Tables":[{"Relation Name":"accounts","future_literal":"target-secret"}],"Workers":[{"Actual Rows":1,"future_literal":"worker-secret"}]},"Triggers":[{"Trigger Name":"audit","future_literal":"trigger-secret"}],"Conflict Arbiter Indexes":["conflict-secret"]}]`
	sanitized, err := sanitizePostgresPlan(plan, 1<<20, newPostgresPlanObfuscator())
	require.NoError(t, err)

	for _, secret := range []string{
		"target-secret",
		"worker-secret",
		"trigger-secret",
		"conflict-secret",
	} {
		require.NotContains(t, sanitized, secret)
	}
	require.Contains(t, sanitized, `"Relation Name":"accounts"`)
	require.Contains(t, sanitized, `"Actual Rows":1`)
}

func TestSanitizePostgresPlanRejectsRetainedFieldWithCompositeValue(t *testing.T) {
	plan := `[{"Plan":{"Relation Name":{"future_literal":"relation-secret"}}}]`
	sanitized, err := sanitizePostgresPlan(plan, 1<<20, newPostgresPlanObfuscator())
	require.Error(t, err)
	require.Empty(t, sanitized)
	require.NotContains(t, err.Error(), "relation-secret")

	_, err = sanitizePostgresPlan(`{}`, 1<<20, newPostgresPlanObfuscator())
	require.Error(t, err)
	_, err = sanitizePostgresPlan(`[] []`, 1<<20, newPostgresPlanObfuscator())
	require.Error(t, err)
}

func TestPostgresPlanHelpers(t *testing.T) {
	require.True(t, isPostgresQueryExplainable("/* app */ WITH users AS (SELECT 1) SELECT * FROM users"))
	require.True(t, isPostgresQueryExplainable("UPDATE users SET name = $1"))
	require.False(t, isPostgresQueryExplainable("VACUUM users"))
	require.False(t, isPostgresQueryExplainable("SELECTED value"))

	parameters, err := postgresNullParameters("SELECT * FROM users WHERE a = $2 OR b = $1 OR c = $2")
	require.NoError(t, err)
	require.Equal(t, "(NULL,NULL)", parameters)
}

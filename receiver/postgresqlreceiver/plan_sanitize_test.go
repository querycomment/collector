// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizePostgresPlanObfuscatesSensitiveExpressions(t *testing.T) {
	raw := `[{"Plan":{"Node Type":"Index Scan","Relation Name":"users","Index Name":"users_pkey","Index Cond":"(id = 42)","Filter":"(email = 'secret@example.com')","Plan Rows":1,"Unknown Secret":"do not keep"}}]`

	plan, err := sanitizePostgresPlan(raw, 4096)

	require.NoError(t, err)
	require.Contains(t, plan, "Index Scan")
	require.Contains(t, plan, "users_pkey")
	require.NotContains(t, plan, "42")
	require.NotContains(t, plan, "secret@example.com")
	require.NotContains(t, plan, "do not keep")
}

func TestSanitizePostgresPlanRejectsOversizedPlan(t *testing.T) {
	raw := `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"users"}}]`
	_, err := sanitizePostgresPlan(raw, len(raw)-1)
	require.ErrorContains(t, err, "exceeds configured size limit")
}

func TestSanitizePostgresPlanEnforcesOutputLimit(t *testing.T) {
	raw := `[{"Plan":{"Filter":"SELECT a FROM b WHERE a.x !* 2"}}]`

	plan, err := sanitizePostgresPlan(raw, len(raw))

	require.Empty(t, plan)
	require.ErrorContains(t, err, "sanitized PostgreSQL plan exceeds configured size limit")
}

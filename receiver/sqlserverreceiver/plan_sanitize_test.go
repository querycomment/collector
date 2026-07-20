// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizeSQLServerPlanRedactsSensitiveAttributes(t *testing.T) {
	rawPlan := "<?xml version=\"1.0\"?>" +
		"<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\">" +
		"<!-- comment-secret -->" +
		"<StmtSimple StatementText=\"SELECT * FROM users WHERE password = 'statement-secret'\" NodeId=\"7\" FutureSensitive=\"future-secret\">" +
		"<ScalarOperator ScalarString=\"[users].[password]=N'scalar-secret'\">" +
		"<Const ConstValue=\"N'const-secret'\" />" +
		"<ColumnReference ParameterCompiledValue=\"N'compiled-secret'\" ParameterRuntimeValue=\"N'runtime-secret'\" />" +
		"<InternalInfo>text-secret</InternalInfo>" +
		"<Extension statementtext=\"SELECT 'lowercase-secret'\" />" +
		"</ScalarOperator></StmtSimple></ShowPlanXML>"

	plan, err := sanitizeSQLServerPlan(context.Background(), rawPlan, 1<<20, newSQLServerPlanAttributeObfuscator())
	require.NoError(t, err)
	for _, secret := range []string{
		"statement-secret",
		"scalar-secret",
		"const-secret",
		"compiled-secret",
		"runtime-secret",
		"comment-secret",
		"text-secret",
		"lowercase-secret",
		"future-secret",
	} {
		require.NotContains(t, plan, secret)
	}
	require.Contains(t, plan, "ShowPlanXML")
	require.Contains(t, plan, "users")
	require.Contains(t, plan, `NodeId="7"`)
	require.Contains(t, plan, `FutureSensitive="?"`)
}

func TestSanitizeSQLServerPlanRejectsUnsafeOrUnboundedXML(t *testing.T) {
	identity := func(value string) (string, error) { return value, nil }

	for name, plan := range map[string]string{
		"doctype":    "<!DOCTYPE ShowPlanXML><ShowPlanXML></ShowPlanXML>",
		"entity":     "<!DOCTYPE x [<!ENTITY secret \"value\">]><ShowPlanXML>&secret;</ShowPlanXML>",
		"malformed":  "<ShowPlanXML><RelOp></ShowPlanXML>",
		"wrong-root": "<not-a-plan></not-a-plan>",
		"multi-root": "<ShowPlanXML></ShowPlanXML><ShowPlanXML></ShowPlanXML>",
	} {
		t.Run(name, func(t *testing.T) {
			sanitized, err := sanitizeSQLServerPlan(context.Background(), plan, 1<<20, identity)
			require.Error(t, err)
			require.Empty(t, sanitized)
		})
	}

	deepPlan := "<ShowPlanXML>" + strings.Repeat("<RelOp>", maxSQLServerPlanDepth) +
		strings.Repeat("</RelOp>", maxSQLServerPlanDepth) + "</ShowPlanXML>"
	plan, err := sanitizeSQLServerPlan(context.Background(), deepPlan, 1<<20, identity)
	require.ErrorContains(t, err, "depth")
	require.Empty(t, plan)

	plan, err = sanitizeSQLServerPlan(context.Background(), "<ShowPlanXML></ShowPlanXML>", 4, identity)
	require.ErrorContains(t, err, "size")
	require.Empty(t, plan)
}

func TestSanitizeSQLServerPlanFailsClosedOnObfuscationError(t *testing.T) {
	rawPlan := "<ShowPlanXML><StmtSimple StatementText=\"SELECT 'super-secret'\" /></ShowPlanXML>"
	plan, err := sanitizeSQLServerPlan(context.Background(), rawPlan, 1<<20, func(string) (string, error) {
		return "", errors.New("forced obfuscation failure")
	})
	require.Error(t, err)
	require.Empty(t, plan)
}

func TestSanitizeSQLServerPlanHonorsContextDuringSanitization(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	plan, err := sanitizeSQLServerPlan(
		ctx,
		"<ShowPlanXML><StmtSimple StatementText=\"SELECT 1\" /></ShowPlanXML>",
		1<<20,
		func(value string) (string, error) {
			cancel()
			return value, nil
		},
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, plan)
}

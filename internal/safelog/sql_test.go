// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package safelog

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestRedactSQLFieldsAndInterpolatedMessages(t *testing.T) {
	core, observed := observer.New(zap.DebugLevel)
	logger := RedactSQL(zap.New(core))
	literal := "super-secret@example.com"

	logger.Error(
		"failed to obfuscate SQL statement: SELECT * FROM users WHERE email = '"+literal+"'",
		zap.String("query", "SELECT '"+literal+"'"),
		zap.Error(errors.New("syntax error near "+literal)),
		zap.String("query_id", "safe-id"),
	)
	entries := observed.All()
	require.Len(t, entries, 1)
	require.Equal(t, "database SQL obfuscation failed", entries[0].Message)
	context := entries[0].ContextMap()
	require.Equal(t, redacted, context["query"])
	require.Equal(t, redacted, context["error"])
	require.Equal(t, "safe-id", context["query_id"])
	require.NotContains(t, entries[0].Message, literal)
}

func TestRedactSQLPreservesMessageButRedactsOpaqueErrors(t *testing.T) {
	core, observed := observer.New(zap.DebugLevel)
	logger := RedactSQL(zap.New(core))

	logger.Warn("database connection failed", zap.Error(errors.New("connection refused")))
	entries := observed.All()
	require.Len(t, entries, 1)
	require.Equal(t, "database connection failed", entries[0].Message)
	require.Equal(t, redacted, entries[0].ContextMap()["error"])
}

func TestRedactSQLCoversWithFieldsRowsAndInterpolatedValues(t *testing.T) {
	core, observed := observer.New(zap.DebugLevel)
	literal := "row-secret"
	logger := RedactSQL(zap.New(core)).With(zap.Error(errors.New(literal)))

	logger.Debug("QueryHash: safe, DataRow: "+literal, zap.Any("atts", map[string]string{"query": literal}))
	logger.Error("failed parsing query_plan. original value: " + literal)

	entries := observed.All()
	require.Len(t, entries, 2)
	for _, entry := range entries {
		require.NotContains(t, entry.Message, literal)
		context := entry.ContextMap()
		require.Equal(t, redacted, context["error"])
		if value, ok := context["atts"]; ok {
			require.Equal(t, redacted, value)
		}
	}
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

// Package safelog contains logging adapters used at upstream integration
// boundaries where database statements may otherwise be recorded on errors.
package safelog

import (
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const redacted = "[REDACTED]"

// RedactSQL returns a logger that removes SQL, plans, and row payloads from
// diagnostic fields and canonicalizes known upstream messages that interpolate
// those values directly. Signal payload sanitization remains the receiver's
// responsibility; this adapter protects only the collector's own logs.
func RedactSQL(logger *zap.Logger) *zap.Logger {
	if logger == nil {
		return zap.NewNop()
	}
	return logger.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return &sqlRedactingCore{Core: core}
	}))
}

type sqlRedactingCore struct {
	zapcore.Core
}

func (c *sqlRedactingCore) With(fields []zapcore.Field) zapcore.Core {
	return &sqlRedactingCore{Core: c.Core.With(redactFields(fields))}
}

func (c *sqlRedactingCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return checked.AddCore(entry, c)
	}
	return checked
}

func (c *sqlRedactingCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	message, _ := redactMessage(entry.Message)
	entry.Message = message
	return c.Core.Write(entry, redactFields(fields))
}

func redactMessage(message string) (string, bool) {
	lower := strings.ToLower(message)
	switch {
	case strings.Contains(lower, "datarow:"):
		return "database query row omitted", true
	case strings.Contains(lower, "original value:"):
		return "database row value omitted", true
	case strings.Contains(lower, "failed getting") && strings.Contains(lower, "row"):
		return "database query rows unavailable", true
	case strings.Contains(lower, "obfuscat") &&
		(strings.Contains(lower, "query") || strings.Contains(lower, "statement") || strings.Contains(lower, "plan")):
		return "database SQL obfuscation failed", true
	case strings.Contains(lower, "explain") &&
		(strings.Contains(lower, "failed") || strings.Contains(lower, "unable")):
		return "database query plan collection failed", true
	default:
		return message, false
	}
}

func redactFields(fields []zapcore.Field) []zapcore.Field {
	if len(fields) == 0 {
		return fields
	}
	redactedFields := make([]zapcore.Field, len(fields))
	for i := range fields {
		field := fields[i]
		key := strings.ToLower(field.Key)
		// Database and conversion errors are opaque server/library text and may
		// quote the rejected SQL or source value. This logger is used only at the
		// upstream logs-receiver boundary, so fail closed for every error field.
		if isSQLField(key) || field.Type == zapcore.ErrorType || key == "error" {
			redactedFields[i] = zap.String(field.Key, redacted)
			continue
		}
		redactedFields[i] = field
	}
	return redactedFields
}

func isSQLField(key string) bool {
	switch key {
	case "query", "query_text", "raw_query", "statement", "sql", "digest_text",
		"plan", "raw_plan", "query_plan", "row", "data_row", "atts":
		return true
	default:
		return false
	}
}

var _ zapcore.Core = (*sqlRedactingCore)(nil)

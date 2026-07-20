// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"errors"
	"strings"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/querycomment/collector/internal/querymetrics"
)

var mysqlPlanObfuscatorConfig = obfuscate.Config{
	SQLExecPlan: obfuscate.JSONConfig{
		Enabled: true,
		ObfuscateSQLValues: []string{
			"query",
			"condition",
			"operation",
			"attached_condition",
		},
		KeepValues: []string{
			// KeepValues applies to an entire value subtree. Only scalar fields
			// whose values are optimizer metadata belong here; object and array
			// fields must remain subject to the fail-closed default redaction.
			"data_read_per_join",
			"eval_cost",
			"filtered",
			"prefix_cost",
			"query_cost",
			"read_cost",
			"rows_examined_per_scan",
			"rows_produced_per_join",
			"query_type",
			"select_id",
			"using_filesort",
			"access_type",
			"covering",
			"estimated_rows",
			"estimated_total_cost",
			"index_access_type",
			"index_name",
			"json_schema_version",
			"row_ids",
			"schema_name",
			"table_name",
		},
	},
}

var mysqlPlanRetainedScalarFields = func() map[string]struct{} {
	fields := make(map[string]struct{}, len(mysqlPlanObfuscatorConfig.SQLExecPlan.KeepValues))
	for _, field := range mysqlPlanObfuscatorConfig.SQLExecPlan.KeepValues {
		fields[field] = struct{}{}
	}
	return fields
}()

func sanitizeMySQLPlan(plan string, maxBytes int, obfuscator *obfuscate.Obfuscator) (string, error) {
	if plan == "" {
		return "", errors.New("empty MySQL plan")
	}
	if len(plan) > maxBytes {
		return "", errors.New("MySQL plan exceeds configured size limit")
	}
	if err := querymetrics.ValidateJSONScalarLeaves(plan, '{', mysqlPlanRetainedScalarFields); err != nil {
		return "", err
	}
	sanitized, err := obfuscator.ObfuscateSQLExecPlan(plan, false)
	if err != nil {
		return "", err
	}
	if len(sanitized) > maxBytes {
		return "", errors.New("sanitized MySQL plan exceeds configured size limit")
	}
	return sanitized, nil
}

func mysqlExplainVerb(query string) (string, bool) {
	query = strings.ToLower(stripLeadingMySQLComments(strings.TrimSpace(query)))
	for _, keyword := range []string{"select", "delete", "insert", "replace", "update"} {
		if strings.HasPrefix(query, keyword) {
			if len(query) == len(keyword) || isSQLSpace(query[len(keyword)]) {
				return keyword, true
			}
		}
	}
	return "", false
}

func stripLeadingMySQLComments(query string) string {
	for {
		query = strings.TrimSpace(query)
		switch {
		case strings.HasPrefix(query, "/*"):
			end := strings.Index(query, "*/")
			if end < 0 {
				return query
			}
			query = query[end+2:]
		case strings.HasPrefix(query, "--"), strings.HasPrefix(query, "#"):
			end := strings.IndexByte(query, '\n')
			if end < 0 {
				return query
			}
			query = query[end+1:]
		default:
			return query
		}
	}
}

func isSQLSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\n' || value == '\r' || value == '('
}

func hasNonTrailingMySQLSemicolon(query string) bool {
	withoutTrailingTerminator := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	return strings.Contains(withoutTrailingTerminator, ";")
}

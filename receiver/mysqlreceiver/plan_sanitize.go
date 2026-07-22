// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"errors"
	"strings"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
)

var mysqlPlanObfuscatorConfig = obfuscate.Config{
	SQLExecPlan: obfuscate.JSONConfig{
		Enabled: true,
		ObfuscateSQLValues: []string{
			"attached_condition",
		},
		KeepValues: []string{
			"access_type",
			"backward_index_scan",
			"cacheable",
			"cost_info",
			"delete",
			"dependent",
			"filtered",
			"first_match",
			"key",
			"key_length",
			"possible_keys",
			"ref",
			"rows_examined_per_join",
			"rows_examined_per_scan",
			"rows_produced_per_join",
			"select_id",
			"table_name",
			"update",
			"used_columns",
			"used_key_parts",
			"using_MRR",
			"using_filesort",
			"using_index",
			"using_join_buffer",
			"using_temporary_table",
		},
	},
}

func obfuscateMySQLPlan(plan string, maxBytes int, obfuscator *obfuscate.Obfuscator) (string, error) {
	if plan == "" {
		return "", errors.New("empty MySQL plan")
	}
	if len(plan) > maxBytes {
		return "", errors.New("MySQL plan exceeds configured size limit")
	}
	obfuscated, err := obfuscator.ObfuscateSQLExecPlan(plan, false)
	if err != nil {
		return "", err
	}
	return obfuscated, nil
}

func canExplainMySQLSample(query string, obfuscator *obfuscate.Obfuscator) bool {
	obfuscated, err := obfuscator.ObfuscateSQLString(query)
	if err != nil {
		return false
	}

	fields := strings.Fields(obfuscated.Query)
	if len(fields) == 0 {
		return false
	}

	switch strings.ToLower(fields[0]) {
	case "select", "table", "delete", "insert", "replace", "update", "with":
		return true
	default:
		return false
	}
}

func hasNonTrailingMySQLSemicolon(query string) bool {
	withoutTrailingTerminator := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	return strings.Contains(withoutTrailingTerminator, ";")
}

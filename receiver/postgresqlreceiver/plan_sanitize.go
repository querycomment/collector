// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"errors"
	"strings"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/querycomment/collector/internal/querymetrics"
)

var postgresPlanFields = obfuscate.JSONConfig{
	Enabled: true,
	ObfuscateSQLValues: []string{
		"Cache Key",
		"Conflict Filter",
		"Function Call",
		"Filter",
		"Hash Cond",
		"Index Cond",
		"Join Filter",
		"Merge Cond",
		"Output",
		"Recheck Cond",
		"Repeatable Seed",
		"Sampling Parameters",
		"TID Cond",
	},
	KeepValues: []string{
		"Actual Loops",
		"Actual Rows",
		"Actual Startup Time",
		"Actual Total Time",
		"Alias",
		"Async Capable",
		"Cache Evictions",
		"Cache Hits",
		"Cache Misses",
		"Cache Overflows",
		"Calls",
		"Command",
		"Conflict Resolution",
		"Conflicting Tuples",
		"Constraint Name",
		"CTE Name",
		"Custom Plan Provider",
		"Execution Time",
		"Function Name",
		// Group Key is intentionally omitted: it is an array of SQL
		// expressions, and KeepValues would expose every literal in it.
		"HashAgg Batches",
		"Hash Batches",
		"Hash Buckets",
		"Heap Fetches",
		"Index Name",
		"Join Type",
		"Local Dirtied Blocks",
		"Local Hit Blocks",
		"Local Read Blocks",
		"Local Written Blocks",
		"Lossy Heap Blocks",
		"Node Type",
		"Parallel Aware",
		"Parent Relationship",
		"Partial Mode",
		"Peak Memory Usage",
		"Plan Rows",
		"Plan Width",
		"Planned Partitions",
		"Planning Time",
		"Relation Name",
		"Rows Removed by Filter",
		"Rows Removed by Index Recheck",
		"Rows Removed by Join Filter",
		"Scan Direction",
		"Schema",
		"Shared Dirtied Blocks",
		"Shared Hit Blocks",
		"Shared Read Blocks",
		"Shared Written Blocks",
		// Sort Key is intentionally omitted for the same reason as Group Key.
		"Sort Method",
		"Sort Space Type",
		"Sort Space Used",
		"Startup Cost",
		"Strategy",
		"Subplan Name",
		"Temp Read Blocks",
		"Temp Written Blocks",
		"Total Cost",
		"Trigger Name",
		"WAL Bytes",
		"WAL FPI",
		"WAL Records",
		"Workers Launched",
		"Workers Planned",
	},
}

var postgresPlanRetainedScalarFields = func() map[string]struct{} {
	fields := make(map[string]struct{}, len(postgresPlanFields.KeepValues))
	for _, field := range postgresPlanFields.KeepValues {
		fields[field] = struct{}{}
	}
	return fields
}()

func newPostgresPlanObfuscator() *obfuscate.Obfuscator {
	return obfuscate.NewObfuscator(obfuscate.Config{
		SQL: obfuscate.SQLConfig{
			DBMS:         "postgresql",
			KeepSQLAlias: true,
			KeepBoolean:  true,
			KeepNull:     true,
		},
		SQLExecPlan:          postgresPlanFields,
		SQLExecPlanNormalize: postgresPlanFields,
	})
}

func sanitizePostgresPlan(plan string, maxBytes int, obfuscator *obfuscate.Obfuscator) (string, error) {
	if plan == "" {
		return "", errors.New("empty PostgreSQL plan")
	}
	if len(plan) > maxBytes {
		return "", errors.New("PostgreSQL plan exceeds configured size limit")
	}
	if err := querymetrics.ValidateJSONScalarLeaves(plan, '[', postgresPlanRetainedScalarFields); err != nil {
		return "", err
	}
	sanitized, err := obfuscator.ObfuscateSQLExecPlan(plan, true)
	if err != nil {
		return "", err
	}
	if len(sanitized) > maxBytes {
		return "", errors.New("sanitized PostgreSQL plan exceeds configured size limit")
	}
	return sanitized, nil
}

func isPostgresQueryExplainable(query string) bool {
	query = strings.ToLower(stripLeadingPostgresComments(strings.TrimSpace(query)))
	for _, keyword := range []string{"select", "insert", "update", "delete", "merge", "values", "with"} {
		if strings.HasPrefix(query, keyword) {
			return len(query) == len(keyword) || isPostgresSQLSpace(query[len(keyword)])
		}
	}
	return false
}

func stripLeadingPostgresComments(query string) string {
	for {
		query = strings.TrimSpace(query)
		switch {
		case strings.HasPrefix(query, "/*"):
			end := strings.Index(query, "*/")
			if end < 0 {
				return query
			}
			query = query[end+2:]
		case strings.HasPrefix(query, "--"):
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

func isPostgresSQLSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\n' || value == '\r' || value == '('
}

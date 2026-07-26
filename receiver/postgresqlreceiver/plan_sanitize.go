// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"errors"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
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

func sanitizePostgresPlan(plan string, maxBytes int) (string, error) {
	if len(plan) > maxBytes {
		return "", errors.New("PostgreSQL plan exceeds configured size limit")
	}

	planObfuscator := newPostgresPlanObfuscator()
	defer planObfuscator.Stop()
	sanitized, err := planObfuscator.ObfuscateSQLExecPlan(plan, true)
	if err != nil {
		return "", err
	}
	if len(sanitized) > maxBytes {
		return "", errors.New("sanitized PostgreSQL plan exceeds configured size limit")
	}
	return sanitized, nil
}

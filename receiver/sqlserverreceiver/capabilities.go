// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func sqlServerQueryStatsColumns(ctx context.Context, db *sql.DB) (map[string]struct{}, error) {
	rows, err := db.QueryContext(ctx, "/* qc-agent */ SELECT TOP 0 * FROM sys.dm_exec_query_stats")
	if err != nil {
		return nil, fmt.Errorf("inspect SQL Server query metrics columns: %w", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("inspect SQL Server query metrics columns: %w", err)
	}
	available := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		available[strings.ToLower(column)] = struct{}{}
	}
	return available, nil
}

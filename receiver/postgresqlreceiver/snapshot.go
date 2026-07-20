// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"fmt"
)

func (s *postgresScraper) readStatementRows(ctx context.Context) ([]postgresStatementRow, error) {
	rows, err := s.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return nil, fmt.Errorf("collect PostgreSQL query metrics: %w", err)
	}
	defer rows.Close()

	statements := make([]postgresStatementRow, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row postgresStatementRow
		if err := row.scan(rows, s.statementCapabilities); err != nil {
			return nil, fmt.Errorf("scan PostgreSQL query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate PostgreSQL query metrics: %w", err)
	}
	return statements, nil
}

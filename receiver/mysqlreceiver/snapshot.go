// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"fmt"
)

func (s *mySQLScraper) readStatementRows(ctx context.Context) ([]mySQLStatementRow, error) {
	rows, err := s.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return nil, fmt.Errorf("collect MySQL query metrics: %w", err)
	}
	defer rows.Close()

	statements := make([]mySQLStatementRow, 0, s.cfg.QueryMetrics.CandidateLimit)
	for rows.Next() {
		var row mySQLStatementRow
		if err := row.scan(rows, s.statementCapabilities); err != nil {
			return nil, fmt.Errorf("scan MySQL query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate MySQL query metrics: %w", err)
	}
	return statements, nil
}

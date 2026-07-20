// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

func (s *sqlServerScraper) readStatementRows(ctx context.Context, scrapeTime time.Time) ([]sqlServerStatementRow, error) {
	lookbackDuration := 2 * s.cfg.ControllerConfig.CollectionInterval
	if !s.lastCollection.IsZero() {
		lookbackDuration = max(lookbackDuration, scrapeTime.Sub(s.lastCollection))
	}
	lookbackSeconds := max(int(math.Ceil(lookbackDuration.Seconds())), 1)

	rows, err := s.db.QueryContext(
		ctx,
		s.statementQuery.text,
		sql.Named("candidate_limit", s.cfg.QueryMetrics.CandidateLimit),
		sql.Named("lookback_seconds", lookbackSeconds),
		sql.Named("max_query_text_bytes", querymetrics.MaxQueryTextBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("collect SQL Server query metrics: %w", err)
	}

	statements := make([]sqlServerStatementRow, 0, s.cfg.QueryMetrics.CandidateLimit)
	for rows.Next() {
		var row sqlServerStatementRow
		if err := row.scan(rows, len(s.statementQuery.fields)); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan SQL Server query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate SQL Server query metrics: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close SQL Server query metric rows: %w", err)
	}
	s.lastCollection = scrapeTime
	return statements, nil
}

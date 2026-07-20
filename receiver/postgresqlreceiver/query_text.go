// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/DataDog/go-sqllexer"
	"github.com/lib/pq"

	"github.com/querycomment/collector/internal/querymetrics"
)

const postgresQueryTextLookup = `/* qc-agent */
WITH selected(queryid, dbid, userid) AS (
  SELECT *
  FROM unnest($1::text[], $2::bigint[], $3::bigint[])
)
SELECT
  pgss.queryid::text,
  pgss.dbid::bigint,
  pgss.userid::bigint,
  CASE
    WHEN COALESCE(octet_length(pgss.query), 0) <= $4 THEN pgss.query
    ELSE NULL
  END,
  COALESCE(octet_length(pgss.query), 0) > $4 AS query_text_oversized
FROM pg_stat_statements AS pgss
INNER JOIN selected
  ON pgss.queryid::text = selected.queryid
 AND pgss.dbid::bigint = selected.dbid
 AND pgss.userid::bigint = selected.userid
WHERE pgss.dbid = (
  SELECT database.oid
  FROM pg_catalog.pg_database AS database
  WHERE database.datname = pg_catalog.current_database()
)`

type postgresQueryText struct {
	text      string
	oversized bool
}

func postgresQueryTextCacheCapacity(limit int) int {
	return min(max(limit*4, 1_000), 100_000)
}

func (s *postgresScraper) identifyStatementRows(rows []postgresStatementRow) {
	for i := range rows {
		row := &rows[i]
		if row.queryText == "" {
			row.planEligible = false
			row.queryID = querymetrics.SQLSignature("postgresql-native\x00" + row.key())
			continue
		}
		row.queryID = querymetrics.SQLSignature(row.queryText)
	}
}

// enrichStatementTexts performs one batched text lookup only for selected
// statements whose normalized text is not cached or whose raw text is needed
// for a plan attempt. Raw SQL remains on the current scrape rows only.
func (s *postgresScraper) enrichStatementTexts(ctx context.Context, rows []postgresStatementRow, includePlanLogs bool) {
	lookupRows := make([]postgresStatementRow, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		textCached := false
		if normalized, ok := s.queryTextCache.Get(row.key()); ok {
			textCached = true
			row.queryText = normalized
			if normalized == "" {
				row.planEligible = false
			}
		}
		planNeedsRaw := includePlanLogs &&
			s.cfg.QueryMetrics.ExplainPlans.Enabled &&
			row.planEligible &&
			!s.postgresPlanKeyCached(row.key())
		if (!textCached && row.queryText == "") || planNeedsRaw {
			lookupRows = append(lookupRows, *row)
		}
	}
	if len(lookupRows) == 0 {
		return
	}

	queryTexts, err := s.fetchPostgresQueryTexts(ctx, lookupRows)
	if err != nil {
		if s.logger != nil {
			s.logger.Debug("PostgreSQL selected query text lookup failed")
		}
		return
	}
	for i := range rows {
		row := &rows[i]
		result, ok := queryTexts[row.key()]
		if !ok {
			continue
		}
		if result.oversized {
			s.queryTextCache.Add(row.key(), "")
			s.planFailureCache.Add(row.key(), struct{}{})
			row.planEligible = false
			continue
		}
		rawQuery := result.text
		if rawQuery == "" {
			// A returned row with NULL/empty text is a deterministic inability to
			// inspect this statement, unlike a row that disappeared between the
			// snapshot and lookup (which is absent from queryTexts and retried).
			s.queryTextCache.Add(row.key(), "")
			s.planFailureCache.Add(row.key(), struct{}{})
			row.planEligible = false
			continue
		}
		normalized, normalizedOK := s.normalize(rawQuery)
		if !normalizedOK || len(normalized) > querymetrics.MaxQueryTextBytes {
			s.queryTextCache.Add(row.key(), "")
			s.planFailureCache.Add(row.key(), struct{}{})
			row.planEligible = false
			continue
		}
		if row.queryText != normalized {
			// pg_stat_statements query identifiers can be replaced or collide.
			// Revalidate a cached normalization against the exact bounded raw
			// statement that may be prepared on this scrape.
			row.queryText = normalized
			s.queryTextCache.Add(row.key(), normalized)
		}
		if includePlanLogs && row.planEligible && !s.postgresPlanKeyCached(row.key()) {
			row.rawQueryText = rawQuery
		}
	}
}

func (s *postgresScraper) postgresPlanKeyCached(key string) bool {
	if _, ok := s.planCache.Get(key); ok {
		return true
	}
	_, ok := s.planFailureCache.Get(key)
	return ok
}

func (s *postgresScraper) fetchPostgresQueryTexts(
	ctx context.Context,
	selected []postgresStatementRow,
) (map[string]postgresQueryText, error) {
	queryIDs := make([]string, 0, len(selected))
	databaseIDs := make([]int64, 0, len(selected))
	userIDs := make([]int64, 0, len(selected))
	seen := make(map[string]struct{}, len(selected))
	for i := range selected {
		key := selected[i].key()
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		queryIDs = append(queryIDs, selected[i].postgresQueryID)
		databaseIDs = append(databaseIDs, selected[i].databaseID)
		userIDs = append(userIDs, selected[i].userID)
	}

	rows, err := s.db.QueryContext(
		ctx,
		postgresQueryTextLookup,
		pq.Array(queryIDs),
		pq.Array(databaseIDs),
		pq.Array(userIDs),
		querymetrics.MaxQueryTextBytes,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	queryTexts := make(map[string]postgresQueryText, len(selected))
	for rows.Next() {
		var queryID string
		var databaseID, userID int64
		var queryText sql.NullString
		var oversized bool
		if err := rows.Scan(&queryID, &databaseID, &userID, &queryText, &oversized); err != nil {
			return nil, err
		}
		key := fmt.Sprintf("%s\x00%d\x00%d", queryID, databaseID, userID)
		text := ""
		if queryText.Valid {
			text = strings.TrimSpace(queryText.String)
		}
		if len(text) > querymetrics.MaxQueryTextBytes {
			text = ""
			oversized = true
		}
		queryTexts[key] = postgresQueryText{text: text, oversized: oversized}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return queryTexts, nil
}

func (s *postgresScraper) normalize(statement string) (string, bool) {
	normalized, _, err := sqllexer.ObfuscateAndNormalize(
		statement,
		s.obfuscator,
		s.normalizer,
		sqllexer.WithDBMS(sqllexer.DBMSPostgres),
	)
	if err != nil || strings.TrimSpace(normalized) == "" {
		return "", false
	}
	return strings.TrimSpace(normalized), true
}

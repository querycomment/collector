// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

const (
	mysqlPlanVariableResetQuery = "/* qc-agent */ SET @querycomment_explain_plan = NULL"
	mysqlPlanResultQuery        = `/* qc-agent */
SELECT
  CASE
    WHEN OCTET_LENGTH(@querycomment_explain_plan) <= ? THEN @querycomment_explain_plan
    ELSE NULL
  END,
  COALESCE(OCTET_LENGTH(@querycomment_explain_plan), 0) > ?`
	mysqlPlanCleanupTimeout = time.Second
)

const mysqlSampleDigestQuery = `/* qc-agent */
SELECT
  CASE WHEN OCTET_LENGTH(computed.digest_text) <= ? THEN computed.digest_text ELSE NULL END,
  COALESCE(OCTET_LENGTH(computed.digest_text), 0) > ?
FROM (SELECT STATEMENT_DIGEST_TEXT(?) AS digest_text) AS computed`

func (s *mySQLScraper) collectExplainPlans(ctx context.Context, rows []mySQLStatementRow, collectedAt time.Time) plog.Logs {
	cfg := s.cfg.QueryMetrics.ExplainPlans
	if !mysqlVersionSupportsExplainInto(s.version) {
		return plog.NewLogs()
	}
	collectionCtx, cancel := context.WithTimeout(ctx, cfg.CollectionTimeout)
	defer cancel()

	events := make([]querymetrics.TopQueryEvent, 0, min(cfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		row := &rows[i]
		if row.runTimeDelta <= 0 || attempts >= cfg.MaxPerInterval || collectionCtx.Err() != nil {
			continue
		}
		cacheKey := row.key()
		if row.queryTextOversized || row.querySampleTextOversized {
			// The SQL projection already replaced the oversized value with an
			// empty string before it crossed the wire. Cache the deterministic
			// failure so it cannot enter the explain path.
			s.planFailureCache.Add(cacheKey, struct{}{})
			continue
		}
		if _, ok := s.planCache.Get(cacheKey); ok {
			continue
		}
		if _, ok := s.planFailureCache.Get(cacheKey); ok {
			continue
		}
		attempts++
		queryCtx, queryCancel := context.WithTimeout(collectionCtx, cfg.QueryTimeout)
		plan, err := s.explainQuery(queryCtx, row)
		queryCancel()
		if err != nil {
			s.planFailureCache.Add(cacheKey, struct{}{})
			if s.logger != nil {
				s.logger.Debug("MySQL query plan collection failed", zap.String("digest", row.queryID), zap.Error(err))
			}
			continue
		}
		planHash := querymetrics.SQLSignature(plan)
		s.planCache.Add(cacheKey, planHash)
		events = append(events, querymetrics.TopQueryEvent{
			Timestamp: collectedAt,
			StringAttributes: map[string]string{
				"db.namespace":  row.schemaName,
				"db.query.text": strings.TrimSpace(row.queryText),
				"mysql.events_statements_summary_by_digest.digest": row.queryID,
				"mysql.query_plan":      plan,
				"mysql.query_plan.hash": planHash,
			},
			IntAttributes: map[string]int64{
				"mysql.count_star": row.execCountDelta,
			},
			DoubleAttributes: map[string]float64{
				"mysql.sum_timer_wait": float64(row.runTimeDelta) / float64(time.Second),
			},
		})
	}
	return querymetrics.BuildTopQueryLogs(metadata.ScopeName, s.agentVersion, "mysql", events)
}

func (s *mySQLScraper) explainQuery(ctx context.Context, row *mySQLStatementRow) (string, error) {
	if !mysqlVersionSupportsExplainInto(s.version) {
		return "", errors.New("query plans require MySQL 8.1 or later")
	}
	sample := strings.TrimSpace(row.querySampleText)
	if sample == "" {
		return "", errors.New("query sample text is unavailable")
	}
	if strings.HasSuffix(sample, "...") {
		return "", errors.New("query sample text is truncated")
	}
	digest := strings.TrimSpace(row.queryText)
	if strings.HasSuffix(digest, "...") {
		return "", errors.New("statement digest text is truncated")
	}
	if hasNonTrailingMySQLSemicolon(digest) || hasNonTrailingMySQLSemicolon(sample) {
		return "", errors.New("multi-statement query samples are not explainable")
	}
	digestVerb, digestOK := mysqlExplainVerb(digest)
	sampleVerb, sampleOK := mysqlExplainVerb(sample)
	if !digestOK || !sampleOK {
		return "", errors.New("statement type is not explainable")
	}
	if digestVerb != sampleVerb {
		return "", errors.New("query sample does not match the statement digest")
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return "", errors.New("could not acquire a connection")
	}
	defer conn.Close()
	var computedDigest sql.NullString
	var computedDigestOversized bool
	if err := conn.QueryRowContext(
		ctx,
		mysqlSampleDigestQuery,
		querymetrics.MaxQueryTextBytes,
		querymetrics.MaxQueryTextBytes,
		sample,
	).Scan(&computedDigest, &computedDigestOversized); err != nil || !computedDigest.Valid || computedDigestOversized {
		return "", errors.New("could not validate the query sample digest")
	}
	sampleDigest := strings.TrimSpace(computedDigest.String)
	if sampleDigest == "" || len(sampleDigest) > querymetrics.MaxQueryTextBytes || strings.HasSuffix(sampleDigest, "...") {
		return "", errors.New("query sample digest is unavailable or truncated")
	}
	if sampleDigest != digest {
		return "", errors.New("query sample does not match the statement digest")
	}
	if row.schemaName != "" {
		escapedSchema := strings.ReplaceAll(row.schemaName, "`", "``")
		if _, err := conn.ExecContext(ctx, "/* qc-agent */ USE `"+escapedSchema+"`"); err != nil {
			return "", errors.New("could not select the query schema")
		}
	}
	if _, err := conn.ExecContext(ctx, mysqlPlanVariableResetQuery); err != nil {
		return "", errors.New("could not initialize query plan collection")
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), mysqlPlanCleanupTimeout)
		defer cleanupCancel()
		_, _ = conn.ExecContext(cleanupCtx, mysqlPlanVariableResetQuery)
	}()
	if _, err := conn.ExecContext(
		ctx,
		"/* qc-agent */ EXPLAIN FORMAT=JSON INTO @querycomment_explain_plan "+sample,
	); err != nil {
		return "", errors.New("could not collect the query plan")
	}
	maxPlanBytes := s.cfg.QueryMetrics.ExplainPlans.MaxPlanBytes
	var rawPlan sql.NullString
	var oversized bool
	if err := conn.QueryRowContext(
		ctx,
		mysqlPlanResultQuery,
		maxPlanBytes,
		maxPlanBytes,
	).Scan(&rawPlan, &oversized); err != nil {
		return "", errors.New("could not read the bounded query plan")
	}
	if oversized {
		return "", errors.New("query plan exceeds the configured size limit")
	}
	if !rawPlan.Valid || rawPlan.String == "" {
		return "", errors.New("query plan is unavailable")
	}
	plan, err := sanitizeMySQLPlan(rawPlan.String, maxPlanBytes, s.planObfuscator)
	if err != nil {
		return "", errors.New("could not sanitize the query plan")
	}
	return plan, nil
}

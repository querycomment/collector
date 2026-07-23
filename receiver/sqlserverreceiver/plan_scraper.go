// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/planxml"
)

const sqlServerExplainPlanEventName = "db.sqlserver.explain_plan"

const sqlServerPlanQuery = `
		/* qc-agent */
		SELECT
		  query_plan,
		  encrypted
		FROM sys.dm_exec_text_query_plan(
		  @plan_handle,
		  @statement_start_offset,
		  @statement_end_offset
		)
`

type sqlServerPlanCacheKey struct {
	planHandle                               string
	statementStartOffset, statementEndOffset int64
}

type sqlServerPlan struct {
	row  *sqlServerStatementRow
	text string
}

type sqlServerPlanScraper struct {
	plansCfg         querymetrics.ExplainPlansConfig
	client           *sqlServerClient
	snapshotStore    *querymetrics.SnapshotStore[sqlServerStatementRow]
	scope            pcommon.InstrumentationScope
	logger           *zap.Logger
	sanitizer        *planxml.Sanitizer
	planCache        *expirable.LRU[sqlServerPlanCacheKey, struct{}]
	planFailureCache *expirable.LRU[sqlServerPlanCacheKey, struct{}]
}

func newSQLServerPlanScraper(
	settings receiver.Settings,
	cfg *Config,
	client *sqlServerClient,
	snapshotStore *querymetrics.SnapshotStore[sqlServerStatementRow],
) *sqlServerPlanScraper {
	plansCfg := cfg.QueryMetrics.ExplainPlans
	scope := pcommon.NewInstrumentationScope()
	scope.SetName(metadata.ScopeName)
	scope.SetVersion(settings.BuildInfo.Version)
	logger := settings.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	return &sqlServerPlanScraper{
		plansCfg:      plansCfg,
		client:        client,
		snapshotStore: snapshotStore,
		scope:         scope,
		logger:        logger,
		sanitizer:     planxml.NewSanitizer(),
		planCache: expirable.NewLRU[sqlServerPlanCacheKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.CacheTTL,
		),
		planFailureCache: expirable.NewLRU[sqlServerPlanCacheKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.FailureCacheTTL,
		),
	}
}

func (s *sqlServerPlanScraper) scrape(ctx context.Context) (plog.Logs, error) {
	if s.client == nil || s.client.db == nil {
		return plog.NewLogs(), errors.New("SQL Server query plan scraper is not started")
	}
	if s.snapshotStore == nil {
		return plog.NewLogs(), nil
	}
	snapshot := s.snapshotStore.Load()
	if len(snapshot.Rows) == 0 {
		return plog.NewLogs(), nil
	}
	plans := s.collectExplainPlans(ctx, snapshot.Rows)
	return s.buildPlanLogs(snapshot.CollectedAt, plans), nil
}

func (s *sqlServerPlanScraper) collectExplainPlans(ctx context.Context, rows []sqlServerStatementRow) []sqlServerPlan {
	collectionCtx, cancel := context.WithTimeout(ctx, s.plansCfg.CollectionTimeout)
	defer cancel()

	plans := make([]sqlServerPlan, 0, min(s.plansCfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		if attempts >= s.plansCfg.MaxPerInterval || collectionCtx.Err() != nil {
			break
		}
		row := &rows[i]
		if !row.planEligible() {
			continue
		}

		key := row.planCacheKey()
		if _, ok := s.planCache.Get(key); ok {
			continue
		}
		if _, ok := s.planFailureCache.Get(key); ok {
			continue
		}

		attempts++
		queryCtx, queryCancel := context.WithTimeout(collectionCtx, s.plansCfg.QueryTimeout)
		plan, err := s.explainQuery(queryCtx, row)
		queryCancel()
		if err != nil {
			s.planFailureCache.Add(key, struct{}{})
			s.logger.Debug(
				"SQL Server query plan collection failed",
				zap.String("query_id", row.queryID),
				zap.Error(err),
			)
			continue
		}

		s.planCache.Add(key, struct{}{})
		plans = append(plans, sqlServerPlan{row: row, text: plan})
	}
	return plans
}

func (s *sqlServerPlanScraper) buildPlanLogs(collectedAt time.Time, plans []sqlServerPlan) plog.Logs {
	logs := plog.NewLogs()
	if len(plans) == 0 {
		return logs
	}
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	s.scope.CopyTo(scopeLogs.Scope())
	records := scopeLogs.LogRecords()
	records.EnsureCapacity(len(plans))

	timestamp := pcommon.NewTimestampFromTime(collectedAt)
	for _, plan := range plans {
		row := plan.row
		record := records.AppendEmpty()
		record.SetTimestamp(timestamp)
		record.SetObservedTimestamp(timestamp)
		record.SetEventName(sqlServerExplainPlanEventName)
		record.Body().SetStr(fmt.Sprintf("Collected SQL Server explain plan for query_id: %s", row.queryID))
		attributes := record.Attributes()
		attributes.PutStr("db.namespace", row.databaseName)
		attributes.PutStr("db.query.id", row.queryID)
		attributes.PutStr("db.query.text", row.queryText)
		attributes.PutStr("db.sqlserver.query_hash", row.queryHash)
		attributes.PutStr("db.sqlserver.query_plan_hash", row.queryPlanHash)
		attributes.PutStr("db.sqlserver.query_plan", plan.text)
		attributes.PutStr("db.sqlserver.query_plan.hash", querymetrics.SQLSignature(plan.text))
	}
	return logs
}

func (s *sqlServerPlanScraper) explainQuery(ctx context.Context, row *sqlServerStatementRow) (string, error) {
	var rawPlan sql.NullString
	var encrypted sql.NullBool
	err := s.client.db.QueryRowContext(
		ctx,
		sqlServerPlanQuery,
		sql.Named("plan_handle", row.planHandle),
		sql.Named("statement_start_offset", row.statementStartOffset),
		sql.Named("statement_end_offset", row.statementEndOffset),
	).Scan(&rawPlan, &encrypted)
	if err != nil {
		return "", fmt.Errorf("query SQL Server plan cache: %w", err)
	}
	if encrypted.Valid && encrypted.Bool {
		return "", errors.New("SQL Server query plan is encrypted")
	}
	if !rawPlan.Valid || rawPlan.String == "" {
		return "", errors.New("SQL Server query plan is unavailable")
	}

	sanitized, err := s.sanitizer.Sanitize([]byte(rawPlan.String), s.plansCfg.MaxPlanBytes)
	if err != nil {
		return "", fmt.Errorf("sanitize SQL Server query plan: %w", err)
	}
	return string(sanitized), nil
}

func (r *sqlServerStatementRow) planEligible() bool {
	return r.elapsedDelta > 0 &&
		len(r.planHandle) > 0 &&
		r.statementStartOffset >= 0 &&
		(r.statementEndOffset == -1 || r.statementEndOffset >= r.statementStartOffset)
}

func (r *sqlServerStatementRow) planCacheKey() sqlServerPlanCacheKey {
	return sqlServerPlanCacheKey{
		planHandle:           string(r.planHandle),
		statementStartOffset: r.statementStartOffset,
		statementEndOffset:   r.statementEndOffset,
	}
}

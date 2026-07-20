// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

const sqlServerPlanLookupQuery = `/* qc-agent */
SELECT CASE
  WHEN DATALENGTH(CONVERT(nvarchar(max), query_plan)) <= @max_plan_utf16_bytes
  THEN CONVERT(nvarchar(max), query_plan)
END
FROM sys.dm_exec_query_plan(@plan_handle)`

func (s *sqlServerScraper) collectExplainPlans(
	ctx context.Context,
	rows []sqlServerStatementRow,
	collectedAt time.Time,
) plog.Logs {
	cfg := s.cfg.QueryMetrics.ExplainPlans
	collectionCtx, cancel := context.WithTimeout(ctx, cfg.CollectionTimeout)
	defer cancel()

	events := make([]querymetrics.TopQueryEvent, 0, min(cfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		row := &rows[i]
		if attempts >= cfg.MaxPerInterval || collectionCtx.Err() != nil {
			break
		}
		if !row.normalized || row.elapsedDelta <= 0 || row.executionDelta <= 0 || len(row.planHandle) == 0 {
			continue
		}
		if _, cached := s.planCache.Get(row.successPlanCacheKey()); cached {
			continue
		}
		if _, cached := s.planFailureCache.Get(row.failurePlanCacheKey()); cached {
			continue
		}

		attempts++
		queryCtx, queryCancel := context.WithTimeout(collectionCtx, cfg.QueryTimeout)
		rawPlan, err := s.loadPlan(queryCtx, row.planHandle, cfg.MaxPlanBytes)
		if err == nil {
			rawPlan, err = sanitizeSQLServerPlan(queryCtx, rawPlan, cfg.MaxPlanBytes, s.obfuscatePlanAttribute)
		}
		queryCancel()
		if err != nil {
			if collectionCtx.Err() == nil && !errors.Is(err, context.Canceled) {
				s.planFailureCache.Add(row.failurePlanCacheKey(), struct{}{})
			}
			if s.logger != nil {
				s.logger.Debug(
					"SQL Server query plan collection failed",
					zap.String("query_hash", row.queryHash),
					zap.String("query_plan_hash", row.queryPlanHash),
				)
			}
			continue
		}

		planSignature := querymetrics.SQLSignature(rawPlan)
		s.planCache.Add(row.successPlanCacheKey(), planSignature)
		events = append(events, s.topQueryEvent(row, rawPlan, planSignature, collectedAt))
	}
	return querymetrics.BuildTopQueryLogs(metadata.ScopeName, s.agentVersion, "sqlserver", events)
}

func (s *sqlServerScraper) loadPlan(ctx context.Context, planHandle []byte, maxPlanBytes int) (string, error) {
	var plan sql.NullString
	err := s.db.QueryRowContext(
		ctx,
		sqlServerPlanLookupQuery,
		sql.Named("plan_handle", planHandle),
		sql.Named("max_plan_utf16_bytes", maxPlanBytes*2),
	).Scan(&plan)
	if err != nil {
		return "", fmt.Errorf("load cached SQL Server query plan: %w", err)
	}
	if !plan.Valid || strings.TrimSpace(plan.String) == "" {
		return "", errors.New("cached SQL Server query plan is unavailable")
	}
	return plan.String, nil
}

func (s *sqlServerScraper) topQueryEvent(
	row *sqlServerStatementRow,
	plan string,
	planSignature string,
	collectedAt time.Time,
) querymetrics.TopQueryEvent {
	stringsAttributes := map[string]string{
		"db.namespace":                   row.databaseName,
		"db.query.text":                  row.queryText,
		"sqlserver.query_hash":           row.queryHash,
		"sqlserver.query_plan":           plan,
		"sqlserver.query_plan_hash":      row.queryPlanHash,
		"sqlserver.query_plan.signature": planSignature,
	}
	intAttributes := map[string]int64{
		"sqlserver.execution_count": row.executionDelta,
	}
	for field, attribute := range map[string]string{
		"total_logical_reads":  "sqlserver.total_logical_reads",
		"total_logical_writes": "sqlserver.total_logical_writes",
		"total_physical_reads": "sqlserver.total_physical_reads",
		"total_rows":           "sqlserver.total_rows",
		"total_grant_kb":       "sqlserver.total_grant_kb",
	} {
		if value, ok := row.deltaFor(s.statementQuery, field); ok {
			intAttributes[attribute] = value
		}
	}
	if s.cfg.Server != "" {
		stringsAttributes["server.address"] = s.cfg.Server
		intAttributes["server.port"] = int64(s.cfg.Port)
	}
	doubleAttributes := map[string]float64{
		"sqlserver.total_elapsed_time": float64(row.elapsedDelta) / 1_000_000,
	}
	if workerTime, ok := row.deltaFor(s.statementQuery, "total_worker_time"); ok {
		doubleAttributes["sqlserver.total_worker_time"] = float64(workerTime) / 1_000_000
	}
	return querymetrics.TopQueryEvent{
		Timestamp:        collectedAt,
		StringAttributes: stringsAttributes,
		IntAttributes:    intAttributes,
		DoubleAttributes: doubleAttributes,
	}
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/DataDog/go-sqllexer"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type sqlServerScraper struct {
	cfg            *Config
	client         *sqlServerClient
	mb             *metadata.MetricsBuilder
	obfuscator     *sqllexer.Obfuscator
	normalizer     *sqllexer.Normalizer
	statementQuery sqlServerStatementQuery
	state          map[string]sqlServerStatementState
}

type sqlServerStatementState struct {
	totalElapsed int64
	lastSeen     time.Time
}

func newSQLServerScraper(settings receiver.Settings, cfg *Config, client *sqlServerClient) *sqlServerScraper {
	return &sqlServerScraper{
		cfg:    cfg,
		client: client,
		mb:     metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		obfuscator: sqllexer.NewObfuscator(
			sqllexer.WithReplacePositionalParameter(true),
			sqllexer.WithReplaceBoolean(true),
			sqllexer.WithReplaceNull(true),
		),
		normalizer: sqllexer.NewNormalizer(
			sqllexer.WithCollectCommands(true),
			sqllexer.WithCollectTables(true),
			sqllexer.WithKeepSQLAlias(true),
		),
		state: make(map[string]sqlServerStatementState),
	}
}

func (s *sqlServerScraper) start(ctx context.Context, _ component.Host) error {
	if s.client == nil || s.client.db == nil {
		return errors.New("SQL Server client is not started")
	}
	availableColumns, err := sqlServerQueryStatsColumns(ctx, s.client.db)
	if err != nil {
		return err
	}
	statementQuery, err := newSQLServerStatementQuery(availableColumns, s.client.azureSQL)
	if err != nil {
		return err
	}

	s.statementQuery = statementQuery
	return nil
}

func (s *sqlServerScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil || s.client.db == nil {
		return pmetric.NewMetrics(), errors.New("SQL Server query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	lookback := max(int(s.cfg.ControllerConfig.CollectionInterval.Seconds())*2, 1)

	rows, err := s.client.db.QueryContext(
		ctx,
		s.statementQuery.text,
		sql.Named("candidate_limit", s.cfg.QueryMetrics.CandidateLimit),
		sql.Named("lookback_seconds", lookback),
	)
	if err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("collect SQL Server query metrics: %w", err)
	}
	defer rows.Close()

	statementRows := make([]sqlServerStatementRow, 0, s.cfg.QueryMetrics.CandidateLimit)
	for rows.Next() {
		var row sqlServerStatementRow
		if err := row.scan(rows, len(s.statementQuery.fields)); err != nil {
			return pmetric.NewMetrics(), fmt.Errorf("scan SQL Server query metrics: %w", err)
		}
		statementRows = append(statementRows, row)
	}
	if err := rows.Err(); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("iterate SQL Server query metrics: %w", err)
	}

	selected := s.selectStatementRows(statementRows, scrapeTime)
	return s.buildStatementMetrics(selected, scrapeTime), nil
}

func (s *sqlServerScraper) buildStatementMetrics(rows []sqlServerStatementRow, scrapeTime time.Time) pmetric.Metrics {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	for i := range rows {
		row := &rows[i]
		normalized, ok := s.normalize(row.queryText)
		if !ok {
			continue
		}
		row.queryID = querymetrics.SQLSignature(normalized)
		row.queryText = querymetrics.LimitQueryText(normalized)
		row.queryHash = hex.EncodeToString(row.rawQueryHash)
		row.queryPlanHash = hex.EncodeToString(row.rawQueryPlanHash)
		row.record(s.mb, timestamp, s.statementQuery)
	}
	return s.mb.Emit()
}

func (s *sqlServerScraper) normalize(statement string) (string, bool) {
	normalized, _, err := sqllexer.ObfuscateAndNormalize(
		statement,
		s.obfuscator,
		s.normalizer,
		sqllexer.WithDBMS(sqllexer.DBMSSQLServer),
	)
	if err != nil || strings.TrimSpace(normalized) == "" {
		return "", false
	}
	return strings.TrimSpace(normalized), true
}

func (s *sqlServerScraper) selectStatementRows(rows []sqlServerStatementRow, now time.Time) []sqlServerStatementRow {
	if s.cfg.QueryMetrics.CandidateLimit > s.cfg.QueryMetrics.Limit {
		s.rankByElapsedTimeDelta(rows, now)
	}
	return rows[:min(s.cfg.QueryMetrics.Limit, len(rows))]
}

func (s *sqlServerScraper) rankByElapsedTimeDelta(rows []sqlServerStatementRow, now time.Time) {
	for i := range rows {
		row := &rows[i]
		key := row.key()
		total := row.values[s.statementQuery.elapsed]
		row.elapsedDelta = total
		if previous, ok := s.state[key]; ok {
			row.elapsedDelta = max(total-previous.totalElapsed, 0)
		}
		s.state[key] = sqlServerStatementState{totalElapsed: total, lastSeen: now}
	}
	maps.DeleteFunc(s.state, func(_ string, previous sqlServerStatementState) bool {
		return now.Sub(previous.lastSeen) > time.Hour
	})
	slices.SortStableFunc(rows, func(a, b sqlServerStatementRow) int {
		return cmp.Compare(b.elapsedDelta, a.elapsedDelta)
	})
}

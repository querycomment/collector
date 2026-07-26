// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/DataDog/go-sqllexer"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

type postgresScraper struct {
	cfg                   *Config
	client                *postgresClient
	statementStore        *querymetrics.SnapshotStore[postgresStatementRow]
	mb                    *metadata.MetricsBuilder
	statementsQuery       string
	statementCapabilities postgresStatementCapabilities
	obfuscator            *sqllexer.Obfuscator
	normalizer            *sqllexer.Normalizer
	state                 map[postgresStatementKey]postgresStatementState
}

type postgresStatementState struct {
	totalTime float64
}

func newPostgresScraper(
	settings receiver.Settings,
	cfg *Config,
	client *postgresClient,
	statementStore *querymetrics.SnapshotStore[postgresStatementRow],
) *postgresScraper {
	return &postgresScraper{
		cfg:            cfg,
		client:         client,
		statementStore: statementStore,
		mb:             metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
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
		state: make(map[postgresStatementKey]postgresStatementState),
	}
}

func (s *postgresScraper) start(context.Context, component.Host) error {
	if s.client == nil || s.client.db == nil {
		return errors.New("PostgreSQL client is not started")
	}
	s.statementCapabilities = postgresStatementCapabilitiesForServerVersion(s.client.serverVersion)
	s.statementsQuery = postgresStatementsQuery(s.statementCapabilities)
	return nil
}

func (s *postgresScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil || s.client.db == nil || s.statementsQuery == "" {
		return pmetric.NewMetrics(), errors.New("PostgreSQL query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	rows, err := s.readStatementRows(ctx)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	selected := s.selectStatementRows(rows)
	texts, err := s.fetchStatementTexts(ctx, selected)
	if err != nil {
		return pmetric.NewMetrics(), err
	}

	metrics, planRows := s.buildStatementMetrics(selected, texts, scrapeTime)
	if s.statementStore != nil {
		s.statementStore.Publish(planRows, scrapeTime)
	}
	return metrics, nil
}

func (s *postgresScraper) buildStatementMetrics(
	rows []postgresStatementRow,
	texts map[postgresStatementKey]string,
	scrapeTime time.Time,
) (pmetric.Metrics, []postgresStatementRow) {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	var planRows []postgresStatementRow
	for i := range rows {
		row := &rows[i]
		rawQuery := strings.TrimSpace(texts[row.key()])
		if rawQuery == "" || strings.EqualFold(rawQuery, "<insufficient privilege>") {
			continue
		}
		normalized, ok := s.normalize(rawQuery)
		if !ok {
			continue
		}
		row.queryID = querymetrics.SQLSignature(normalized)
		row.queryText = querymetrics.LimitQueryText(normalized)
		row.record(s.mb, timestamp, s.statementCapabilities)

		if s.statementStore != nil {
			if len(rawQuery) <= querymetrics.MaxQueryTextBytes {
				row.rawQueryText = rawQuery
			}
			planRows = append(planRows, *row)
		}
	}
	return s.mb.Emit(), planRows
}

func (s *postgresScraper) normalize(statement string) (string, bool) {
	normalized, _, err := obfuscateAndNormalizePostgresQuery(statement, s.obfuscator, s.normalizer)
	if err != nil || strings.TrimSpace(normalized) == "" {
		return "", false
	}
	return strings.TrimSpace(normalized), true
}

func obfuscateAndNormalizePostgresQuery(
	statement string,
	obfuscator *sqllexer.Obfuscator,
	normalizer *sqllexer.Normalizer,
) (string, *sqllexer.StatementMetadata, error) {
	return sqllexer.ObfuscateAndNormalize(
		statement,
		obfuscator,
		normalizer,
		sqllexer.WithDBMS(sqllexer.DBMSPostgres),
	)
}

func (s *postgresScraper) selectStatementRows(rows []postgresStatementRow) []postgresStatementRow {
	previous := s.state
	next := make(map[postgresStatementKey]postgresStatementState, len(rows))
	selected := rows[:0]

	for i := range rows {
		row := &rows[i]
		key := row.key()
		next[key] = postgresStatementState{totalTime: row.totalTime}
		prior, ok := previous[key]
		if !ok || row.totalTime <= prior.totalTime {
			continue
		}
		row.totalTimeDelta = row.totalTime - prior.totalTime
		selected = append(selected, *row)
	}
	s.state = next
	if len(previous) == 0 {
		return nil
	}

	slices.SortFunc(selected, func(a, b postgresStatementRow) int {
		return cmp.Compare(b.totalTimeDelta, a.totalTimeDelta)
	})
	return selected[:min(s.cfg.QueryMetrics.Limit, len(selected))]
}

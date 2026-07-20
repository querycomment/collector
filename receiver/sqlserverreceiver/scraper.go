// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"cmp"
	"context"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/DataDog/go-sqllexer"
	_ "github.com/microsoft/go-mssqldb"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

//go:embed templates/queryMetrics.tmpl
var sqlServerStatementsQueryTemplate string

var sqlServerStatementsQueryTmpl = template.Must(
	template.New("sqlServerStatementsQuery").Option("missingkey=error").Parse(sqlServerStatementsQueryTemplate),
)

var sqlServerStatementFields = []string{
	"execution_count",
	"total_worker_time",
	"total_physical_reads",
	"total_logical_writes",
	"total_logical_reads",
	"total_clr_time",
	"total_elapsed_time",
	"total_rows",
	"total_dop",
	"total_grant_kb",
	"total_used_grant_kb",
	"total_ideal_grant_kb",
	"total_reserved_threads",
	"total_used_threads",
	"total_columnstore_segment_reads",
	"total_columnstore_segment_skips",
	"total_spills",
}

type sqlServerStatementQuery struct {
	text                string
	fields              []string
	executions, elapsed int // positions of execution_count and total_elapsed_time in fields
}

type sqlServerScraper struct {
	cfg            *Config
	db             *sql.DB
	mb             *metadata.MetricsBuilder
	openDB         func(string, string) (*sql.DB, error)
	obfuscator     *sqllexer.Obfuscator
	normalizer     *sqllexer.Normalizer
	statementQuery sqlServerStatementQuery
	state          map[string]sqlServerStatementState
	azureSQL       bool
	agentVersion   string
}

type sqlServerStatementState struct {
	totalElapsed int64
	lastSeen     time.Time
}

func newSQLServerScraper(settings receiver.Settings, cfg *Config) *sqlServerScraper {
	return &sqlServerScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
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
	db, err := s.openDB("sqlserver", sqlServerDSN(s.cfg))
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for SQL Server query metrics: %w", err)
	}

	var engineEdition int
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)").Scan(&engineEdition); err != nil {
		_ = db.Close()
		return fmt.Errorf("detect SQL Server engine edition: %w", err)
	}
	availableColumns, err := sqlServerQueryStatsColumns(ctx, db)
	if err != nil {
		_ = db.Close()
		return err
	}
	statementQuery, err := newSQLServerStatementQuery(availableColumns, engineEdition == 5)
	if err != nil {
		_ = db.Close()
		return err
	}

	s.db = db
	s.azureSQL = engineEdition == 5
	s.statementQuery = statementQuery
	return nil
}

func (s *sqlServerScraper) shutdown(context.Context) error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func sqlServerDSN(cfg *Config) string {
	if cfg.DataSource != "" {
		return cfg.DataSource
	}
	return fmt.Sprintf("server=%s;user id=%s;password=%s;port=%d", cfg.Server, cfg.Username, string(cfg.Password), cfg.Port)
}

func (s *sqlServerScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.db == nil {
		return pmetric.NewMetrics(), errors.New("SQL Server query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	now := pcommon.NewTimestampFromTime(scrapeTime)
	lookback := max(int(s.cfg.ControllerConfig.CollectionInterval.Seconds())*2, 1)

	rows, err := s.db.QueryContext(
		ctx,
		s.statementQuery.text,
		sql.Named("candidate_limit", s.cfg.QueryMetrics.CandidateLimit),
		sql.Named("lookback_seconds", lookback),
	)
	if err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("collect SQL Server query metrics: %w", err)
	}
	defer rows.Close()

	planRows := make([]sqlServerStatementRow, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row sqlServerStatementRow
		if err := row.scan(rows, len(s.statementQuery.fields)); err != nil {
			return pmetric.NewMetrics(), fmt.Errorf("scan SQL Server query metrics: %w", err)
		}
		planRows = append(planRows, row)
	}
	if err := rows.Err(); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("iterate SQL Server query metrics: %w", err)
	}

	selected := s.selectStatementRows(planRows, scrapeTime)
	for i := range selected {
		row := &selected[i]
		normalized, ok := s.normalize(row.queryText)
		if !ok {
			continue
		}
		row.queryText = normalized
		row.queryID = querymetrics.SQLSignature(normalized)
		row.queryHash = hex.EncodeToString(row.rawQueryHash)
		row.queryPlanHash = hex.EncodeToString(row.rawQueryPlanHash)
		row.record(s.mb, now, s.statementQuery)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("sqlserver")
	resource.SetDbSystemName("sqlserver")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	return querymetrics.AddCollectorVersion(s.mb.Emit(), s.agentVersion), nil
}

// selectStatementRows only computes interval deltas when SQL fetched a wider
// pool than can be emitted. Equal limits already describe the same result set,
// so sorting and retaining counter state cannot change the selection.
func (s *sqlServerScraper) selectStatementRows(rows []sqlServerStatementRow, now time.Time) []sqlServerStatementRow {
	if s.cfg.QueryMetrics.CandidateLimit > s.cfg.QueryMetrics.Limit {
		s.rankByElapsedTimeDelta(rows, now)
	}
	return rows[:min(s.cfg.QueryMetrics.Limit, len(rows))]
}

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

func newSQLServerStatementQuery(available map[string]struct{}, azureSQL bool) (sqlServerStatementQuery, error) {
	fields := make([]string, 0, len(sqlServerStatementFields))
	for _, field := range sqlServerStatementFields {
		if _, ok := available[field]; ok {
			fields = append(fields, field)
		}
	}
	statementQuery := sqlServerStatementQuery{
		fields:     fields,
		executions: slices.Index(fields, "execution_count"),
		elapsed:    slices.Index(fields, "total_elapsed_time"),
	}
	if statementQuery.executions < 0 || statementQuery.elapsed < 0 {
		return sqlServerStatementQuery{}, errors.New("sys.dm_exec_query_stats is missing execution_count or total_elapsed_time")
	}
	params := struct {
		AzureSQL bool
		Fields   []string
	}{AzureSQL: azureSQL, Fields: fields}
	var query strings.Builder
	if err := sqlServerStatementsQueryTmpl.Execute(&query, params); err != nil {
		return sqlServerStatementQuery{}, fmt.Errorf("execute SQL Server statement query template: %w", err)
	}
	statementQuery.text = query.String()
	return statementQuery, nil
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

// rankByElapsedTimeDelta sorts rows in place, most recently active plans first,
// and records every row's counters in s.state so the next scrape sees correct deltas.
func (s *sqlServerScraper) rankByElapsedTimeDelta(rows []sqlServerStatementRow, now time.Time) {
	for i := range rows {
		row := &rows[i]
		key := row.key()
		total := row.values[s.statementQuery.elapsed]
		row.elapsedDelta = total
		if previous, ok := s.state[key]; ok {
			// Group sums cover only recently executed cache rows, so a smaller
			// total usually means members aged out of the lookback window, not
			// new work; ranking it as the full total would let stale cumulative
			// time crowd out genuinely active statements.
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

type sqlServerStatementRow struct {
	rawQueryHash, rawQueryPlanHash               []byte
	queryID, queryHash, queryPlanHash, queryText string
	databaseName                                 string
	values                                       []int64 // one per sqlServerStatementQuery.fields, in order
	elapsedDelta                                 int64
}

func (r *sqlServerStatementRow) scan(rows *sql.Rows, fieldCount int) error {
	r.values = make([]int64, fieldCount)
	dest := make([]any, 0, fieldCount+4)
	dest = append(dest, &r.rawQueryHash, &r.rawQueryPlanHash, &r.queryText, &r.databaseName)
	for i := range r.values {
		dest = append(dest, &r.values[i])
	}
	return rows.Scan(dest...)
}

func (r *sqlServerStatementRow) key() string {
	return r.databaseName + "\x00" + string(r.rawQueryHash) + "\x00" + string(r.rawQueryPlanHash)
}

func (r *sqlServerStatementRow) record(mb *metadata.MetricsBuilder, timestamp pcommon.Timestamp, query sqlServerStatementQuery) {
	for i, field := range query.fields {
		value := r.values[i]
		switch field {
		case "execution_count":
			mb.RecordSqlserverStmtExecutionCountDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_worker_time":
			mb.RecordSqlserverStmtTotalWorkerTimeMsDataPoint(timestamp, float64(value)/1000, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_physical_reads":
			mb.RecordSqlserverStmtTotalPhysicalReadsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_logical_writes":
			mb.RecordSqlserverStmtTotalLogicalWritesDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_logical_reads":
			mb.RecordSqlserverStmtTotalLogicalReadsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_clr_time":
			mb.RecordSqlserverStmtTotalClrTimeMsDataPoint(timestamp, float64(value)/1000, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_elapsed_time":
			mb.RecordSqlserverStmtTotalElapsedTimeMsDataPoint(timestamp, float64(value)/1000, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_rows":
			mb.RecordSqlserverStmtTotalRowsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_dop":
			mb.RecordSqlserverStmtTotalDopDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_grant_kb":
			mb.RecordSqlserverStmtTotalGrantKbDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_used_grant_kb":
			mb.RecordSqlserverStmtTotalUsedGrantKbDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_ideal_grant_kb":
			mb.RecordSqlserverStmtTotalIdealGrantKbDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_reserved_threads":
			mb.RecordSqlserverStmtTotalReservedThreadsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_used_threads":
			mb.RecordSqlserverStmtTotalUsedThreadsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_columnstore_segment_reads":
			mb.RecordSqlserverStmtTotalColumnstoreSegmentReadsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_columnstore_segment_skips":
			mb.RecordSqlserverStmtTotalColumnstoreSegmentSkipsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		case "total_spills":
			mb.RecordSqlserverStmtTotalSpillsDataPoint(timestamp, value, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
		}
	}
	if executions := r.values[query.executions]; executions > 0 {
		average := float64(r.values[query.elapsed]) / float64(executions) / 1000
		mb.RecordSqlserverStmtAvgElapsedTimeMsDataPoint(timestamp, average, r.queryID, r.queryHash, r.queryPlanHash, r.queryText, r.databaseName)
	}
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"cmp"
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/DataDog/go-sqllexer"
	_ "github.com/lib/pq"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

//go:embed templates/queryMetrics.tmpl
var postgresStatementsQueryTemplate string

var postgresStatementsQueryTmpl = template.Must(
	template.New("postgresStatementsQuery").Option("missingkey=error").Parse(postgresStatementsQueryTemplate),
)

const (
	postgresVersion13 = 130000
	postgresVersion17 = 170000
)

type postgresScraper struct {
	cfg             *Config
	db              *sql.DB
	mb              *metadata.MetricsBuilder
	statementsQuery string
	walStats        bool // pg_stat_statements exposes wal_records/wal_bytes on PostgreSQL 13+
	openDB          func(driverName, dsn string) (*sql.DB, error)
	obfuscator      *sqllexer.Obfuscator
	normalizer      *sqllexer.Normalizer
	state           map[string]postgresStatementState
	agentVersion    string
}

type postgresStatementState struct {
	totalTime float64
	lastSeen  time.Time
}

func newPostgresScraper(settings receiver.Settings, cfg *Config) *postgresScraper {
	return &postgresScraper{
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
		state: make(map[string]postgresStatementState),
	}
}

func (s *postgresScraper) start(ctx context.Context, _ component.Host) error {
	dsn, err := postgresDSN(s.cfg)
	if err != nil {
		return err
	}
	db, err := s.openDB("postgres", dsn)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for PostgreSQL query metrics: %w", err)
	}
	var serverVersion int
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT current_setting('server_version_num')::int").Scan(&serverVersion); err != nil {
		_ = db.Close()
		return fmt.Errorf("read PostgreSQL server version: %w", err)
	}
	s.db = db
	s.applyServerVersion(serverVersion)
	return nil
}

func (s *postgresScraper) applyServerVersion(serverVersion int) {
	s.statementsQuery = postgresStatementsQuery(serverVersion)
	s.walStats = serverVersion >= postgresVersion13
}

func (s *postgresScraper) shutdown(context.Context) error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *postgresScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.db == nil {
		return pmetric.NewMetrics(), errors.New("PostgreSQL query metrics scraper is not started")
	}
	now := time.Now()
	timestamp := pcommon.NewTimestampFromTime(now)

	rows, err := s.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("collect PostgreSQL query metrics: %w", err)
	}
	defer rows.Close()

	statements := make([]postgresStatementRow, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row postgresStatementRow
		if err := row.scan(rows, s.walStats); err != nil {
			return pmetric.NewMetrics(), fmt.Errorf("scan PostgreSQL query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("iterate PostgreSQL query metrics: %w", err)
	}

	selected := s.topStatementsByTotalTimeDelta(statements, now)
	for i := range selected {
		row := &selected[i]
		normalized, ok := s.normalize(row.queryText)
		if !ok {
			continue
		}
		row.queryText = normalized
		row.queryID = querymetrics.SQLSignature(normalized)
		row.record(s.mb, timestamp, s.walStats)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("postgresql")
	resource.SetDbSystemName("postgresql")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	return querymetrics.AddCollectorVersion(s.mb.Emit(), s.agentVersion), nil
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

// topStatementsByTotalTimeDelta records every row for the next snapshot, then
// returns the configured number of statements that did work since the prior scrape.
func (s *postgresScraper) topStatementsByTotalTimeDelta(rows []postgresStatementRow, now time.Time) []postgresStatementRow {
	for i := range rows {
		row := &rows[i]
		key := row.key()
		row.totalTimeDelta = row.totalTime
		if previous, ok := s.state[key]; ok && row.totalTime >= previous.totalTime {
			row.totalTimeDelta = row.totalTime - previous.totalTime
		}
		s.state[key] = postgresStatementState{totalTime: row.totalTime, lastSeen: now}
	}
	maps.DeleteFunc(s.state, func(_ string, previous postgresStatementState) bool {
		return now.Sub(previous.lastSeen) > time.Hour
	})
	slices.SortStableFunc(rows, func(a, b postgresStatementRow) int {
		return cmp.Compare(b.totalTimeDelta, a.totalTimeDelta)
	})
	activeEnd := slices.IndexFunc(rows, func(row postgresStatementRow) bool {
		return row.totalTimeDelta <= 0
	})
	if activeEnd < 0 {
		activeEnd = len(rows)
	}
	return rows[:min(s.cfg.QueryMetrics.Limit, activeEnd)]
}

func postgresDSN(cfg *Config) (string, error) {
	host, port, err := net.SplitHostPort(cfg.Endpoint)
	if err != nil {
		return "", fmt.Errorf("parse PostgreSQL endpoint: %w", err)
	}
	database := cfg.Databases[0]
	dsn := &url.URL{
		Scheme: "postgresql",
		User:   url.UserPassword(cfg.Username, string(cfg.Password)),
		Host:   net.JoinHostPort(host, port),
		Path:   "/" + database,
	}
	query := dsn.Query()
	switch {
	case cfg.Insecure:
		query.Set("sslmode", "disable")
	case cfg.InsecureSkipVerify:
		query.Set("sslmode", "require")
	default:
		query.Set("sslmode", "verify-full")
	}
	if cfg.CAFile != "" {
		query.Set("sslrootcert", cfg.CAFile)
	}
	if cfg.CertFile != "" {
		query.Set("sslcert", cfg.CertFile)
	}
	if cfg.KeyFile != "" {
		query.Set("sslkey", cfg.KeyFile)
	}
	dsn.RawQuery = query.Encode()
	return dsn.String(), nil
}

type postgresStatementsQueryParams struct {
	TotalTime, MeanTime, MinTime, MaxTime, StddevTime string
	ReadTime, WriteTime                               string
	WALStats                                          bool
}

func postgresStatementsQuery(serverVersion int) string {
	params := postgresStatementsQueryParams{
		TotalTime:  "pgss.total_exec_time",
		MeanTime:   "pgss.mean_exec_time",
		MinTime:    "pgss.min_exec_time",
		MaxTime:    "pgss.max_exec_time",
		StddevTime: "pgss.stddev_exec_time",
		ReadTime:   "pgss.blk_read_time",
		WriteTime:  "pgss.blk_write_time",
		WALStats:   serverVersion >= postgresVersion13,
	}
	switch {
	case serverVersion < postgresVersion13:
		params.TotalTime = "pgss.total_time"
		params.MeanTime = "pgss.mean_time"
		params.MinTime = "pgss.min_time"
		params.MaxTime = "pgss.max_time"
		params.StddevTime = "pgss.stddev_time"
	case serverVersion >= postgresVersion17:
		params.ReadTime = "pgss.shared_blk_read_time"
		params.WriteTime = "pgss.shared_blk_write_time"
	}
	var query strings.Builder
	if err := postgresStatementsQueryTmpl.Execute(&query, params); err != nil {
		panic(fmt.Errorf("execute PostgreSQL statement query template: %w", err))
	}
	return query.String()
}

type postgresStatementRow struct {
	postgresQueryId, queryID, queryText, databaseName, roleName            string
	databaseID, userID                                                     int64
	calls, rows, sharedHit, sharedRead, sharedDirtied, sharedWritten       int64
	tempRead, tempWritten, walRecords, walBytes                            int64
	totalTime, meanTime, minTime, maxTime, stddevTime, readTime, writeTime float64
	totalTimeDelta                                                         float64
}

func (r *postgresStatementRow) scan(rows *sql.Rows, walStats bool) error {
	dest := []any{
		&r.postgresQueryId, &r.databaseID, &r.userID, &r.queryText, &r.databaseName, &r.roleName,
		&r.calls, &r.totalTime, &r.meanTime, &r.minTime, &r.maxTime, &r.stddevTime,
		&r.rows, &r.sharedHit, &r.sharedRead, &r.sharedDirtied, &r.sharedWritten,
		&r.tempRead, &r.tempWritten,
	}
	if walStats {
		dest = append(dest, &r.walRecords, &r.walBytes)
	}
	dest = append(dest, &r.readTime, &r.writeTime)
	if err := rows.Scan(dest...); err != nil {
		return err
	}
	r.queryText = strings.TrimSpace(r.queryText)
	return nil
}

func (r *postgresStatementRow) key() string {
	return fmt.Sprintf("%s\x00%d\x00%d", r.postgresQueryId, r.databaseID, r.userID)
}

func (r *postgresStatementRow) record(mb *metadata.MetricsBuilder, timestamp pcommon.Timestamp, walStats bool) {
	mb.RecordPostgresqlStmtCallsDataPoint(timestamp, r.calls, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTotalExecTimeDataPoint(timestamp, r.totalTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMeanExecTimeDataPoint(timestamp, r.meanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMinExecTimeDataPoint(timestamp, r.minTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMaxExecTimeDataPoint(timestamp, r.maxTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtStddevExecTimeDataPoint(timestamp, r.stddevTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtRowsDataPoint(timestamp, r.rows, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksHitDataPoint(timestamp, r.sharedHit, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksReadDataPoint(timestamp, r.sharedRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksDirtiedDataPoint(timestamp, r.sharedDirtied, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksWrittenDataPoint(timestamp, r.sharedWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksReadDataPoint(timestamp, r.tempRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksWrittenDataPoint(timestamp, r.tempWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	if walStats {
		mb.RecordPostgresqlStmtWalRecordsDataPoint(timestamp, r.walRecords, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtWalBytesDataPoint(timestamp, r.walBytes, r.queryID, r.queryText, r.databaseName, r.roleName)
	}
	mb.RecordPostgresqlStmtBlkReadTimeDataPoint(timestamp, r.readTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtBlkWriteTimeDataPoint(timestamp, r.writeTime, r.queryID, r.queryText, r.databaseName, r.roleName)
}

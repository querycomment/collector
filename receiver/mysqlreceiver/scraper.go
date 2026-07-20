// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"text/template"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

var tlsConfigCounter atomic.Uint64

//go:embed templates/queryMetrics.tmpl
var mysqlStatementsQueryTemplate string

var mysqlStatementsQueryTmpl = template.Must(
	template.New("mysqlStatementsQuery").Option("missingkey=error").Parse(mysqlStatementsQueryTemplate),
)

var mysqlVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)`)

type mySQLScraper struct {
	cfg                   *Config
	db                    *sql.DB
	mb                    *metadata.MetricsBuilder
	tlsName               string
	version               string
	statementsQuery       string
	advancedDigestColumns bool
	agentVersion          string
	openDB                func(string, string) (*sql.DB, error)
}

func newMySQLScraper(settings receiver.Settings, cfg *Config) *mySQLScraper {
	return &mySQLScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
	}
}

func (s *mySQLScraper) start(ctx context.Context, _ component.Host) error {
	dsn, err := s.mySQLDSN(ctx)
	if err != nil {
		return err
	}
	db, err := s.openDB("mysql", dsn)
	if err != nil {
		s.deregisterTLS()
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		s.deregisterTLS()
		return fmt.Errorf("connect for MySQL query metrics: %w", err)
	}
	// Version detection is cached for the lifetime of the scraper. The
	// standard query remains the safe fallback if the version cannot be read.
	var version string
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT VERSION()").Scan(&version); err == nil {
		s.version = version
	}
	s.advancedDigestColumns = s.hasAdvancedDigestColumns()
	s.statementsQuery = mysqlStatementsQuery(s.advancedDigestColumns, s.cfg.QueryMetrics.Limit)
	s.db = db
	return nil
}

func (s *mySQLScraper) shutdown(context.Context) error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	s.deregisterTLS()
	return err
}

func (s *mySQLScraper) mySQLDSN(ctx context.Context) (string, error) {
	driverConfig := mysql.NewConfig()
	driverConfig.Net = string(s.cfg.Transport)
	driverConfig.Addr = s.cfg.Endpoint
	driverConfig.User = s.cfg.Username
	driverConfig.Passwd = string(s.cfg.Password)
	driverConfig.DBName = s.cfg.Database
	driverConfig.ParseTime = true
	driverConfig.Timeout = 5 * time.Second
	driverConfig.AllowNativePasswords = s.cfg.AllowNativePasswords

	if !s.cfg.TLS.Insecure {
		tlsConfig, err := s.cfg.TLS.LoadTLSConfig(ctx)
		if err != nil {
			return "", fmt.Errorf("load MySQL TLS config: %w", err)
		}
		s.tlsName = fmt.Sprintf("querycomment-%d", tlsConfigCounter.Add(1))
		if err := mysql.RegisterTLSConfig(s.tlsName, tlsConfig); err != nil {
			return "", fmt.Errorf("register MySQL TLS config: %w", err)
		}
		driverConfig.TLSConfig = s.tlsName
	}
	return driverConfig.FormatDSN(), nil
}

func (s *mySQLScraper) deregisterTLS() {
	if s.tlsName == "" {
		return
	}
	mysql.DeregisterTLSConfig(s.tlsName)
	s.tlsName = ""
}

func (s *mySQLScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.db == nil {
		return pmetric.NewMetrics(), fmt.Errorf("MySQL query metrics scraper is not started")
	}
	now := pcommon.NewTimestampFromTime(time.Now())

	rows, err := s.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("collect MySQL query metrics: %w", err)
	}
	defer rows.Close()

	statements := make([]mySQLStatementRow, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row mySQLStatementRow
		if err := row.scan(rows, s.advancedDigestColumns); err != nil {
			return pmetric.NewMetrics(), fmt.Errorf("scan MySQL query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("iterate MySQL query metrics: %w", err)
	}

	for i := range statements {
		statements[i].record(s.mb, now, s.advancedDigestColumns)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("mysql")
	resource.SetDbSystemName("mysql")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	return querymetrics.AddCollectorVersion(s.mb.Emit(), s.agentVersion), nil
}

func (s *mySQLScraper) hasAdvancedDigestColumns() bool {
	return mysqlVersionSupportsAdvancedDigest(s.version)
}

func mysqlVersionSupportsAdvancedDigest(version string) bool {
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return false
	}
	matches := mysqlVersionPattern.FindStringSubmatch(version)
	if len(matches) != 4 {
		return false
	}
	major, errMajor := strconv.Atoi(matches[1])
	minor, errMinor := strconv.Atoi(matches[2])
	patch, errPatch := strconv.Atoi(matches[3])
	if errMajor != nil || errMinor != nil || errPatch != nil {
		return false
	}
	return major > 8 || (major == 8 && (minor > 0 || (minor == 0 && patch >= 31)))
}

func mysqlStatementsQuery(advanced bool, limit int) string {
	var query bytes.Buffer
	if err := mysqlStatementsQueryTmpl.Execute(&query, struct {
		Advanced bool
		Limit    int
	}{Advanced: advanced, Limit: limit}); err != nil {
		panic(fmt.Errorf("execute MySQL statement query template: %w", err))
	}
	return query.String()
}

type mySQLStatementRow struct {
	queryID, queryText, schemaName                                        string
	execCount, runTime, lockTime, rowsExamined, rowsSent, rowsAffected    int64
	errors, warnings, tmpDiskTables, tmpTables, sortMergePasses, sortRows int64
	noIndexUsed, noGoodIndexUsed, selectFullJoin, selectFullRangeJoin     int64
	selectRange, selectRangeCheck, selectScan, sortRange, sortScan        int64
	p95, p99                                                              float64
	maxTotalMemory                                                        int64
}

func (r *mySQLStatementRow) scan(rows *sql.Rows, advanced bool) error {
	destinations := []any{
		&r.queryID, &r.queryText, &r.schemaName,
		&r.execCount, &r.runTime, &r.lockTime,
		&r.rowsExamined, &r.rowsSent, &r.rowsAffected, &r.errors, &r.warnings,
		&r.tmpDiskTables, &r.tmpTables, &r.sortMergePasses, &r.sortRows,
		&r.noIndexUsed, &r.noGoodIndexUsed, &r.selectFullJoin, &r.selectFullRangeJoin,
		&r.selectRange, &r.selectRangeCheck, &r.selectScan, &r.sortRange, &r.sortScan,
	}
	if advanced {
		destinations = append(destinations, &r.p95, &r.p99, &r.maxTotalMemory)
	}
	return rows.Scan(destinations...)
}

func (r *mySQLStatementRow) record(mb *metadata.MetricsBuilder, timestamp pcommon.Timestamp, advanced bool) {
	queryText := strings.TrimSpace(r.queryText)
	mb.RecordMysqlStmtExecCountDataPoint(timestamp, r.execCount, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtRunTimeDataPoint(timestamp, r.runTime, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtLockTimeDataPoint(timestamp, r.lockTime, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtRowsExaminedDataPoint(timestamp, r.rowsExamined, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtRowsSentDataPoint(timestamp, r.rowsSent, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtRowsAffectedDataPoint(timestamp, r.rowsAffected, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtErrorsDataPoint(timestamp, r.errors, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtWarningsDataPoint(timestamp, r.warnings, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtTmpDiskTablesDataPoint(timestamp, r.tmpDiskTables, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtTmpTablesDataPoint(timestamp, r.tmpTables, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSortMergePassesDataPoint(timestamp, r.sortMergePasses, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSortRowsDataPoint(timestamp, r.sortRows, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtNoIndexUsedDataPoint(timestamp, r.noIndexUsed, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtNoGoodIndexUsedDataPoint(timestamp, r.noGoodIndexUsed, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSelectFullJoinDataPoint(timestamp, r.selectFullJoin, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSelectFullRangeJoinDataPoint(timestamp, r.selectFullRangeJoin, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSelectRangeDataPoint(timestamp, r.selectRange, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSelectRangeCheckDataPoint(timestamp, r.selectRangeCheck, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSelectScanDataPoint(timestamp, r.selectScan, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSortRangeDataPoint(timestamp, r.sortRange, r.queryID, queryText, r.schemaName)
	mb.RecordMysqlStmtSortScanDataPoint(timestamp, r.sortScan, r.queryID, queryText, r.schemaName)
	if advanced {
		mb.RecordMysqlStmtP95DataPoint(timestamp, r.p95, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtP99DataPoint(timestamp, r.p99, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtMaxTotalMemoryDataPoint(timestamp, r.maxTotalMemory, r.queryID, queryText, r.schemaName)
	}
}

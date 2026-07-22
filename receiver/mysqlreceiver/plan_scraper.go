// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

const (
	mysqlLocalExplainProcedureQuery        = "/* qc-agent */ CALL explain_statement(?)"
	mysqlQueryCommentExplainProcedureQuery = "/* qc-agent */ CALL querycomment.explain_statement(?)"
	mysqlExplainPlanEventName              = "db.mysql.explain_plan"
)

type mySQLPlanScraper struct {
	plansCfg         querymetrics.ExplainPlansConfig
	client           *mySQLClient
	snapshotStore    *querymetrics.SnapshotStore[mySQLStatementRow]
	databaseResource pcommon.Resource
	scope            pcommon.InstrumentationScope
	logger           *zap.Logger
	planCache        *expirable.LRU[mySQLStatementKey, struct{}]
	planFailureCache *expirable.LRU[mySQLStatementKey, struct{}]
	planObfuscator   *obfuscate.Obfuscator
}

func newMySQLPlanScraper(
	settings receiver.Settings,
	cfg *Config,
	client *mySQLClient,
	snapshotStore *querymetrics.SnapshotStore[mySQLStatementRow],
) *mySQLPlanScraper {
	scope := pcommon.NewInstrumentationScope()
	scope.SetName(metadata.ScopeName)
	scope.SetVersion(settings.BuildInfo.Version)
	logger := settings.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	plansCfg := cfg.QueryMetrics.ExplainPlans

	return &mySQLPlanScraper{
		plansCfg:         plansCfg,
		client:           client,
		snapshotStore:    snapshotStore,
		databaseResource: querymetrics.NewDatabaseResource("mysql", settings),
		scope:            scope,
		logger:           logger,
		planCache: expirable.NewLRU[mySQLStatementKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.CacheTTL,
		),
		planFailureCache: expirable.NewLRU[mySQLStatementKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.FailureCacheTTL,
		),
		planObfuscator: obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig),
	}
}

func (s *mySQLPlanScraper) scrape(ctx context.Context) (plog.Logs, error) {
	if s.client == nil || s.client.db == nil {
		return plog.NewLogs(), errors.New("MySQL query plan scraper is not started")
	}
	if !mysqlVersionSupportsQuerySampleText(s.client.version) || s.snapshotStore == nil {
		return plog.NewLogs(), nil
	}
	snapshot := s.snapshotStore.Load()
	if len(snapshot.Rows) == 0 {
		return plog.NewLogs(), nil
	}
	return s.collectExplainPlans(ctx, snapshot.Rows, snapshot.CollectedAt), nil
}

func (s *mySQLPlanScraper) collectExplainPlans(
	ctx context.Context,
	rows []mySQLStatementRow,
	collectedAt time.Time,
) plog.Logs {
	collectionCtx, cancel := context.WithTimeout(ctx, s.plansCfg.CollectionTimeout)
	defer cancel()

	plans := make([]mySQLPlan, 0, min(s.plansCfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		if attempts >= s.plansCfg.MaxPerInterval || collectionCtx.Err() != nil {
			break
		}
		row := &rows[i]
		if row.runTimeDelta <= 0 {
			continue
		}
		key := row.key()
		if s.planCache.Contains(key) || s.planFailureCache.Contains(key) {
			continue
		}

		attempts++
		queryCtx, queryCancel := context.WithTimeout(collectionCtx, s.plansCfg.QueryTimeout)
		plan, err := s.explainQuery(queryCtx, row)
		queryCancel()
		if err != nil {
			s.planFailureCache.Add(key, struct{}{})
			s.logger.Debug("MySQL query plan collection failed", zap.String("digest", row.queryID), zap.Error(err))
			continue
		}

		s.planCache.Add(key, struct{}{})
		plans = append(plans, mySQLPlan{row: row, text: plan})
	}
	return s.buildPlanLogs(collectedAt, plans)
}

type mySQLPlan struct {
	row  *mySQLStatementRow
	text string
}

func (s *mySQLPlanScraper) buildPlanLogs(collectedAt time.Time, plans []mySQLPlan) plog.Logs {
	logs := plog.NewLogs()
	if len(plans) == 0 {
		return logs
	}
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	s.databaseResource.CopyTo(resourceLogs.Resource())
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
		record.SetEventName(mysqlExplainPlanEventName)
		record.Body().SetStr(fmt.Sprintf("Collected MySQL explain plan for query_id: %s", row.queryID))
		attributes := record.Attributes()
		attributes.PutStr("db.namespace", row.schemaName)
		attributes.PutStr("db.query.id", row.queryID)
		attributes.PutStr("db.query.text", querymetrics.LimitQueryText(strings.TrimSpace(row.queryText)))
		attributes.PutStr("db.mysql.query_plan", plan.text)
		attributes.PutStr("db.mysql.query_plan.hash", querymetrics.SQLSignature(plan.text))
	}
	return logs
}

func (s *mySQLPlanScraper) explainQuery(ctx context.Context, row *mySQLStatementRow) (string, error) {
	sample := strings.TrimSpace(row.querySampleText)
	if sample == "" || row.querySampleTextOversized {
		return "", errors.New("query sample text is unavailable")
	}
	if strings.HasSuffix(sample, "...") {
		return "", errors.New("query sample text is truncated")
	}
	if hasNonTrailingMySQLSemicolon(sample) {
		return "", errors.New("multi-statement query samples are not explainable")
	}
	if !canExplainMySQLSample(sample, s.planObfuscator) {
		return "", errors.New("statement type is not explainable")
	}

	conn, err := s.client.db.Conn(ctx)
	if err != nil {
		return "", errors.New("could not acquire a connection")
	}
	defer conn.Close()

	if row.schemaName != "" {
		escapedSchema := strings.ReplaceAll(row.schemaName, "`", "``")
		if _, err := conn.ExecContext(ctx, "/* qc-agent */ USE `"+escapedSchema+"`"); err != nil {
			return "", errors.New("could not select the query schema")
		}
	}
	rawPlan, err := readMySQLPlan(ctx, conn, row.schemaName, sample)
	if err != nil {
		return "", errors.New("could not collect the query plan")
	}
	plan, err := obfuscateMySQLPlan(rawPlan, s.plansCfg.MaxPlanBytes, s.planObfuscator)
	if err != nil {
		return "", errors.New("could not obfuscate the query plan")
	}
	return plan, nil
}

func readMySQLPlan(ctx context.Context, conn *sql.Conn, schemaName string, sample string) (string, error) {
	if schemaName != "" {
		plan, err := callMySQLExplainProcedure(ctx, conn, mysqlLocalExplainProcedureQuery, sample)
		if err == nil {
			return plan, nil
		}
	}
	return callMySQLExplainProcedure(ctx, conn, mysqlQueryCommentExplainProcedureQuery, sample)
}

func callMySQLExplainProcedure(ctx context.Context, conn *sql.Conn, query string, sample string) (string, error) {
	var rawPlan sql.NullString
	if err := conn.QueryRowContext(ctx, query, sample).Scan(&rawPlan); err != nil {
		return "", err
	}
	if !rawPlan.Valid || rawPlan.String == "" {
		return "", errors.New("query plan is unavailable")
	}
	return rawPlan.String, nil
}

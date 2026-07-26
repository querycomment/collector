// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/lib/pq"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

const (
	postgresPreparedParameterCountQuery = "/* qc-agent */ SELECT cardinality(parameter_types) FROM pg_prepared_statements WHERE name = $1"
	postgresSetGenericPlanMode          = "/* qc-agent */ SET plan_cache_mode = force_generic_plan"
	postgresExplainStatementQuery       = "/* qc-agent */ SELECT querycomment.explain_statement($1)"
	postgresPreparedStatementNamePrefix = "qc_"
)

var errPostgresExplainHelperUnavailable = errors.New("PostgreSQL explain helper is unavailable")

var postgresParameterPattern = regexp.MustCompile(`(?:^|[^'])\$[1-9][0-9]*(?:$|[^'])`)

type postgresPlan struct {
	row  *postgresStatementRow
	text string
}

type postgresPlanScraper struct {
	plansCfg           querymetrics.ExplainPlansConfig
	client             *postgresClient
	snapshotStore      *querymetrics.SnapshotStore[postgresStatementRow]
	scope              pcommon.InstrumentationScope
	logger             *zap.Logger
	planCache          *expirable.LRU[postgresStatementKey, struct{}]
	planFailureCache   *expirable.LRU[postgresStatementKey, struct{}]
	explainUnavailable atomic.Bool
}

func newPostgresPlanScraper(
	settings receiver.Settings,
	cfg *Config,
	client *postgresClient,
	snapshotStore *querymetrics.SnapshotStore[postgresStatementRow],
) *postgresPlanScraper {
	scope := pcommon.NewInstrumentationScope()
	scope.SetName(metadata.ScopeName)
	scope.SetVersion(settings.BuildInfo.Version)
	logger := settings.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	plansCfg := cfg.QueryMetrics.ExplainPlans
	return &postgresPlanScraper{
		plansCfg:      plansCfg,
		client:        client,
		snapshotStore: snapshotStore,
		scope:         scope,
		logger:        logger,
		planCache: expirable.NewLRU[postgresStatementKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.CacheTTL,
		),
		planFailureCache: expirable.NewLRU[postgresStatementKey, struct{}](
			plansCfg.CacheSize,
			nil,
			plansCfg.FailureCacheTTL,
		),
	}
}

func (s *postgresPlanScraper) start(context.Context, component.Host) error {
	s.explainUnavailable.Store(false)
	return nil
}

func (s *postgresPlanScraper) scrape(ctx context.Context) (plog.Logs, error) {
	if s.client == nil || s.client.db == nil {
		return plog.NewLogs(), errors.New("PostgreSQL query plan scraper is not started")
	}
	if s.explainUnavailable.Load() {
		return plog.NewLogs(), nil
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

func (s *postgresPlanScraper) collectExplainPlans(
	ctx context.Context,
	rows []postgresStatementRow,
) []postgresPlan {
	collectionCtx, cancel := context.WithTimeout(ctx, s.plansCfg.CollectionTimeout)
	defer cancel()

	plans := make([]postgresPlan, 0, min(s.plansCfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		if attempts >= s.plansCfg.MaxPerInterval || collectionCtx.Err() != nil {
			break
		}
		row := &rows[i]
		statement, ok := s.statementForPlan(row)
		if !ok {
			continue
		}
		key := row.key()
		if s.planCache.Contains(key) || s.planFailureCache.Contains(key) {
			continue
		}

		attempts++
		queryCtx, queryCancel := context.WithTimeout(collectionCtx, s.plansCfg.QueryTimeout)
		plan, err := s.explainQuery(queryCtx, row.queryID, statement)
		queryCancel()
		if err != nil {
			explainUnavailable := errors.Is(err, errPostgresExplainHelperUnavailable)
			if explainUnavailable {
				s.explainUnavailable.Store(true)
			} else {
				s.planFailureCache.Add(key, struct{}{})
			}
			s.logger.Debug(
				"PostgreSQL query plan collection failed",
				zap.String("query_id", row.queryID),
				zap.Error(err),
			)
			if explainUnavailable {
				break
			}
			continue
		}

		s.planCache.Add(key, struct{}{})
		plans = append(plans, postgresPlan{row: row, text: plan})
	}
	return plans
}

func (s *postgresPlanScraper) statementForPlan(row *postgresStatementRow) (string, bool) {
	if s.client == nil || row.databaseID != s.client.databaseID || row.queryID == "" {
		return "", false
	}
	if !isPostgresQueryExplainable(row.queryText, s.client.serverVersion) {
		return "", false
	}

	statement := strings.TrimSuffix(strings.TrimSpace(row.rawQueryText), ";")
	if statement == "" || strings.Contains(statement, ";") {
		return "", false
	}
	return statement, true
}

func isPostgresQueryExplainable(query string, serverVersion int) bool {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "select", "table", "delete", "insert", "update", "with", "values":
		return true
	case "merge":
		return serverVersion >= 150000
	default:
		return false
	}
}

func (s *postgresPlanScraper) explainQuery(
	ctx context.Context,
	queryID string,
	statement string,
) (string, error) {
	conn, err := s.client.db.Conn(ctx)
	if err != nil {
		return "", errors.New("could not acquire a PostgreSQL plan connection")
	}
	defer conn.Close()

	statementToExplain := statement
	if postgresStatementHasParameters(statement) {
		if _, err := conn.ExecContext(ctx, postgresSetGenericPlanMode); err != nil {
			return "", errors.New("could not configure PostgreSQL plan collection")
		}

		preparedName := postgresPreparedStatementNamePrefix + queryID
		if _, err := conn.ExecContext(ctx, "/* qc-agent */ PREPARE "+preparedName+" AS "+statement); err != nil {
			return "", errors.New("could not prepare the PostgreSQL query")
		}
		defer cleanupPostgresPreparedStatement(conn, preparedName)

		var parameterCount int
		if err := conn.QueryRowContext(ctx, postgresPreparedParameterCountQuery, preparedName).Scan(&parameterCount); err != nil {
			return "", errors.New("could not inspect the PostgreSQL prepared query")
		}
		statementToExplain = "EXECUTE " + preparedName + postgresNullArguments(parameterCount)
	}

	var rawPlan string
	if err := conn.QueryRowContext(ctx, postgresExplainStatementQuery, statementToExplain).Scan(&rawPlan); err != nil {
		if postgresExplainHelperIsUnavailable(err) {
			return "", errPostgresExplainHelperUnavailable
		}
		return "", errors.New("could not collect the PostgreSQL query plan")
	}
	if rawPlan == "" {
		return "", errors.New("PostgreSQL query plan is unavailable")
	}

	plan, err := sanitizePostgresPlan(rawPlan, s.plansCfg.MaxPlanBytes)
	if err != nil {
		return "", errors.New("could not sanitize the PostgreSQL query plan")
	}
	return plan, nil
}

func postgresExplainHelperIsUnavailable(err error) bool {
	var postgresErr *pq.Error
	if !errors.As(err, &postgresErr) || postgresErr.Where != "" {
		return false
	}
	switch postgresErr.Code {
	case "3F000", "42501", "42883":
		return true
	default:
		return false
	}
}

func postgresStatementHasParameters(statement string) bool {
	return postgresParameterPattern.MatchString(statement)
}

func cleanupPostgresPreparedStatement(conn *sql.Conn, preparedName string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = conn.ExecContext(ctx, "/* qc-agent */ DEALLOCATE "+preparedName)
}

func postgresNullArguments(count int) string {
	if count == 0 {
		return ""
	}
	return "(" + strings.TrimSuffix(strings.Repeat("NULL,", count), ",") + ")"
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

const maxPostgresPlanBytes = 16 << 20

var postgresParameterPattern = regexp.MustCompile(`\$(\d+)`)

func (s *postgresScraper) collectExplainPlans(ctx context.Context, rows []postgresStatementRow, collectedAt time.Time) plog.Logs {
	cfg := s.cfg.QueryMetrics.ExplainPlans
	collectionCtx, cancel := context.WithTimeout(ctx, cfg.CollectionTimeout)
	defer cancel()

	events := make([]querymetrics.TopQueryEvent, 0, min(cfg.MaxPerInterval, len(rows)))
	attempts := 0
	for i := range rows {
		row := &rows[i]
		if !row.planEligible || row.queryID == "" || row.rawQueryText == "" ||
			attempts >= cfg.MaxPerInterval || collectionCtx.Err() != nil {
			continue
		}
		cacheKey := row.key()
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
				s.logger.Debug(
					"PostgreSQL query plan collection failed",
					zap.String("query_id", row.queryID),
					zap.String("reason", err.Error()),
				)
			}
			continue
		}

		planHash := querymetrics.SQLSignature(plan)
		s.planCache.Add(cacheKey, planHash)
		events = append(events, querymetrics.TopQueryEvent{
			Timestamp: collectedAt,
			StringAttributes: map[string]string{
				"db.namespace":               row.databaseName,
				"db.query.text":              row.queryText,
				"postgresql.queryid":         row.postgresQueryID,
				"postgresql.rolname":         row.roleName,
				"postgresql.query_plan":      plan,
				"postgresql.query_plan.hash": planHash,
			},
			IntAttributes: map[string]int64{
				"postgresql.calls": row.callsDelta,
			},
			DoubleAttributes: map[string]float64{
				"postgresql.total_exec_time": row.totalTimeDelta,
			},
		})
	}
	return querymetrics.BuildTopQueryLogs(metadata.ScopeName, s.agentVersion, "postgresql", events)
}

func postgresPlanCaptureBlock(
	preparedName string,
	parameters string,
	cursorName string,
	maxPlanBytes int,
) (string, error) {
	if !isSafePostgresGeneratedIdentifier(preparedName) || !isSafePostgresGeneratedIdentifier(cursorName) {
		return "", errors.New("invalid generated PostgreSQL plan identifier")
	}
	if !isSafePostgresNullParameters(parameters) {
		return "", errors.New("invalid generated PostgreSQL plan parameters")
	}
	if maxPlanBytes <= 0 || maxPlanBytes > maxPostgresPlanBytes {
		return "", errors.New("invalid PostgreSQL plan size limit")
	}
	return fmt.Sprintf(`/* qc-agent */
DO $querycomment_plan$
DECLARE
  raw_plan json;
  plan_text text;
  plan_result refcursor := '%s';
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) EXECUTE %s%s' INTO raw_plan;
  plan_text := raw_plan::text;
  IF plan_text IS NOT NULL AND octet_length(plan_text) <= %d THEN
    OPEN plan_result NO SCROLL FOR SELECT plan_text, FALSE;
  ELSE
    OPEN plan_result NO SCROLL FOR SELECT NULL::text, TRUE;
  END IF;
END
$querycomment_plan$;`, cursorName, preparedName, parameters, maxPlanBytes), nil
}

func isSafePostgresGeneratedIdentifier(value string) bool {
	if len(value) == 0 || len(value) > 63 {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		if character >= 'a' && character <= 'z' || character == '_' ||
			i > 0 && character >= '0' && character <= '9' {
			continue
		}
		return false
	}
	return true
}

func isSafePostgresNullParameters(value string) bool {
	if value == "" {
		return true
	}
	if len(value) < len("(NULL)") || value[0] != '(' || value[len(value)-1] != ')' {
		return false
	}
	for position := 1; position < len(value)-1; {
		if position+len("NULL") > len(value)-1 || value[position:position+len("NULL")] != "NULL" {
			return false
		}
		position += len("NULL")
		if position == len(value)-1 {
			return true
		}
		if value[position] != ',' {
			return false
		}
		position++
	}
	return false
}

func (s *postgresScraper) explainQuery(ctx context.Context, row *postgresStatementRow) (string, error) {
	rawQuery := strings.TrimSpace(row.rawQueryText)
	if rawQuery == "" || strings.EqualFold(rawQuery, "<insufficient privilege>") {
		return "", errors.New("query text is unavailable")
	}
	if strings.HasSuffix(rawQuery, "...") {
		return "", errors.New("query text is truncated")
	}
	rawNormalized, normalizedOK := s.normalize(rawQuery)
	if !normalizedOK || len(rawNormalized) > querymetrics.MaxQueryTextBytes {
		return "", errors.New("query text cannot be normalized safely")
	}
	normalized := strings.TrimSpace(row.queryText)
	if normalized != rawNormalized {
		return "", errors.New("query text changed since normalization")
	}
	withoutTrailingTerminator := strings.TrimSpace(strings.TrimSuffix(normalized, ";"))
	if strings.Contains(withoutTrailingTerminator, ";") {
		return "", errors.New("multi-statement query is not explainable")
	}
	if !isPostgresQueryExplainable(normalized) {
		return "", errors.New("statement type is not explainable")
	}
	parameters, err := postgresNullParameters(rawQuery)
	if err != nil {
		return "", errors.New("query parameters are invalid")
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return "", errors.New("could not acquire a connection")
	}
	defer conn.Close()

	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", errors.New("could not begin a read-only transaction")
	}
	planSuffix := querymetrics.SQLSignature(row.key())[:24]
	preparedName := "qc_" + planSuffix
	prepared := false
	defer func() {
		_ = tx.Rollback()
		if !prepared {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Second)
		defer cleanupCancel()
		_, _ = conn.ExecContext(cleanupCtx, "/* qc-agent */ DEALLOCATE "+preparedName)
	}()

	if _, err := tx.ExecContext(
		ctx,
		"/* qc-agent */ SELECT set_config('statement_timeout', $1, true)",
		s.cfg.QueryMetrics.ExplainPlans.QueryTimeout.String(),
	); err != nil {
		return "", errors.New("could not set the local statement timeout")
	}
	if s.serverVersion >= 120000 {
		if _, err := tx.ExecContext(ctx, "/* qc-agent */ SET LOCAL plan_cache_mode = force_generic_plan"); err != nil {
			return "", errors.New("could not select a generic plan")
		}
	}
	if _, err := tx.ExecContext(ctx, "/* qc-agent */ PREPARE "+preparedName+" AS "+rawQuery); err != nil {
		return "", errors.New("could not prepare the query")
	}
	prepared = true

	cursorName := "qc_plan_" + planSuffix
	captureBlock, err := postgresPlanCaptureBlock(
		preparedName,
		parameters,
		cursorName,
		s.cfg.QueryMetrics.ExplainPlans.MaxPlanBytes,
	)
	if err != nil {
		return "", errors.New("could not build the bounded query plan request")
	}
	if _, err := tx.ExecContext(ctx, captureBlock); err != nil {
		return "", errors.New("could not collect the query plan")
	}
	var rawPlan sql.NullString
	var oversized bool
	if err := tx.QueryRowContext(
		ctx,
		"/* qc-agent */ FETCH FORWARD 1 FROM "+cursorName,
	).Scan(&rawPlan, &oversized); err != nil {
		return "", errors.New("could not read the bounded query plan")
	}
	if oversized {
		return "", errors.New("query plan exceeds the configured size limit")
	}
	if !rawPlan.Valid || rawPlan.String == "" {
		return "", errors.New("query plan is unavailable")
	}
	if _, err := tx.ExecContext(ctx, "/* qc-agent */ DEALLOCATE "+preparedName); err != nil {
		return "", errors.New("could not deallocate the prepared query")
	}
	prepared = false

	plan, err := sanitizePostgresPlan(rawPlan.String, s.cfg.QueryMetrics.ExplainPlans.MaxPlanBytes, s.planObfuscator)
	if err != nil {
		return "", errors.New("could not sanitize the query plan")
	}
	return plan, nil
}

func postgresNullParameters(query string) (string, error) {
	matches := postgresParameterPattern.FindAllStringSubmatch(query, -1)
	maximum := 0
	for _, match := range matches {
		position, err := strconv.Atoi(match[1])
		if err != nil || position <= 0 || position > 65_535 {
			return "", fmt.Errorf("invalid PostgreSQL parameter position %q", match[1])
		}
		maximum = max(maximum, position)
	}
	if maximum == 0 {
		return "", nil
	}
	return "(" + strings.TrimSuffix(strings.Repeat("NULL,", maximum), ",") + ")", nil
}

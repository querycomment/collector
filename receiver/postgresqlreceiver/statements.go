// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"strings"
	"text/template"

	"github.com/lib/pq"
)

//go:embed templates/queryMetrics.tmpl
var postgresStatementsQueryTemplate string

var postgresStatementsQueryTmpl = template.Must(
	template.New("postgresStatementsQuery").Option("missingkey=error").Parse(postgresStatementsQueryTemplate),
)

const postgresQueryTextLookup = `
	/* qc-agent */
	WITH selected(queryid, dbid, userid) AS (
	  SELECT *
	  FROM unnest($1::text[], $2::bigint[], $3::bigint[])
	)
	SELECT
	  pgss.queryid::text,
	  pgss.dbid::bigint,
	  pgss.userid::bigint,
	  pgss.query
	FROM pg_stat_statements AS pgss
	INNER JOIN selected
	  ON pgss.queryid::text = selected.queryid
	 AND pgss.dbid::bigint = selected.dbid
	 AND pgss.userid::bigint = selected.userid
`

const (
	postgresVersion13 = 130000
	postgresVersion17 = 170000
)

type postgresStatementCapabilities struct {
	TotalTime, MeanTime, MinTime, MaxTime, StddevTime string
	ReadTime, WriteTime                               string
	WALStats                                          bool
}

func postgresStatementCapabilitiesForServerVersion(serverVersion int) postgresStatementCapabilities {
	capabilities := postgresStatementCapabilities{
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
		capabilities.TotalTime = "pgss.total_time"
		capabilities.MeanTime = "pgss.mean_time"
		capabilities.MinTime = "pgss.min_time"
		capabilities.MaxTime = "pgss.max_time"
		capabilities.StddevTime = "pgss.stddev_time"
	case serverVersion >= postgresVersion17:
		capabilities.ReadTime = "pgss.shared_blk_read_time"
		capabilities.WriteTime = "pgss.shared_blk_write_time"
	}
	return capabilities
}

func postgresStatementsQuery(capabilities postgresStatementCapabilities) string {
	var query strings.Builder
	if err := postgresStatementsQueryTmpl.Execute(&query, capabilities); err != nil {
		panic(fmt.Errorf("execute PostgreSQL statement query template: %w", err))
	}
	return query.String()
}

func (s *postgresScraper) readStatementRows(ctx context.Context) ([]postgresStatementRow, error) {
	rows, err := s.client.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return nil, fmt.Errorf("collect PostgreSQL query metrics: %w", err)
	}
	defer rows.Close()

	statements := make([]postgresStatementRow, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row postgresStatementRow
		if err := row.scan(rows, s.statementCapabilities); err != nil {
			return nil, fmt.Errorf("scan PostgreSQL query metrics: %w", err)
		}
		statements = append(statements, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate PostgreSQL query metrics: %w", err)
	}
	return statements, nil
}

func (s *postgresScraper) fetchStatementTexts(
	ctx context.Context,
	selected []postgresStatementRow,
) (map[postgresStatementKey]string, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	queryIDs := make([]string, 0, len(selected))
	databaseIDs := make([]int64, 0, len(selected))
	userIDs := make([]int64, 0, len(selected))
	for i := range selected {
		queryIDs = append(queryIDs, selected[i].postgresQueryID)
		databaseIDs = append(databaseIDs, selected[i].databaseID)
		userIDs = append(userIDs, selected[i].userID)
	}

	rows, err := s.client.db.QueryContext(
		ctx,
		postgresQueryTextLookup,
		pq.Array(queryIDs),
		pq.Array(databaseIDs),
		pq.Array(userIDs),
	)
	if err != nil {
		return nil, fmt.Errorf("collect selected PostgreSQL query text: %w", err)
	}
	defer rows.Close()

	texts := make(map[postgresStatementKey]string, len(selected))
	for rows.Next() {
		var queryID string
		var databaseID, userID int64
		var queryText sql.NullString
		if err := rows.Scan(&queryID, &databaseID, &userID, &queryText); err != nil {
			return nil, fmt.Errorf("scan selected PostgreSQL query text: %w", err)
		}
		if !queryText.Valid {
			continue
		}
		texts[postgresStatementKey{
			postgresQueryID: queryID,
			databaseID:      databaseID,
			userID:          userID,
		}] = strings.TrimSpace(queryText.String)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate selected PostgreSQL query text: %w", err)
	}
	return texts, nil
}

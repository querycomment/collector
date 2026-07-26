// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"database/sql"
	"strconv"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type sqlServerStatementRow struct {
	rawQueryHash, rawQueryPlanHash, planHandle   []byte
	queryID, queryHash, queryPlanHash, queryText string
	databaseName                                 string
	databaseID                                   sql.NullInt64
	statementStartOffset, statementEndOffset     int64
	values                                       []int64
	elapsedDelta                                 int64
	stateKey                                     string
}

func (r *sqlServerStatementRow) scan(rows *sql.Rows, fieldCount int) error {
	r.values = make([]int64, fieldCount)
	dest := make([]any, 0, fieldCount+8)
	dest = append(
		dest,
		&r.rawQueryHash,
		&r.rawQueryPlanHash,
		&r.planHandle,
		&r.statementStartOffset,
		&r.statementEndOffset,
		&r.databaseID,
		&r.queryText,
		&r.databaseName,
	)
	for i := range r.values {
		dest = append(dest, &r.values[i])
	}
	return rows.Scan(dest...)
}

func (r *sqlServerStatementRow) key() string {
	databaseID := "unknown"
	if r.databaseID.Valid {
		databaseID = strconv.FormatInt(r.databaseID.Int64, 10)
	}
	key := databaseID + "\x00" + string(r.rawQueryHash) + "\x00" + string(r.rawQueryPlanHash)
	if !r.databaseID.Valid {
		key += "\x00" + string(r.planHandle)
	}
	return key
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

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

func (s *sqlServerScraper) buildStatementMetrics(rows []sqlServerStatementRow, scrapeTime time.Time) pmetric.Metrics {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	startTimes := make(map[string]pcommon.Timestamp, len(rows))
	for i := range rows {
		row := &rows[i]
		if row.suppressMetrics {
			continue
		}
		row.record(s.mb, timestamp, s.statementQuery)
		startTimes[row.metricKey()] = pcommon.NewTimestampFromTime(row.startTime)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("sqlserver")
	resource.SetDbSystemName("sqlserver")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	metrics := querymetrics.AddAgentVersion(s.mb.Emit(), s.agentVersion)
	querymetrics.SetSumStartTimestamps(metrics, startTimes, "database_name", "query_hash", "query_plan_hash")
	return metrics
}

func (r *sqlServerStatementRow) record(mb *metadata.MetricsBuilder, timestamp pcommon.Timestamp, query sqlServerStatementQuery) {
	for i, field := range query.fields {
		value := r.values[i]
		if len(r.cumulativeValues) == len(r.values) {
			value = r.cumulativeValues[i]
		}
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

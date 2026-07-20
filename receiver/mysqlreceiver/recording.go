// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

func (s *mySQLScraper) buildStatementMetrics(rows []mySQLStatementRow, scrapeTime time.Time) pmetric.Metrics {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	startTimes := make(map[string]pcommon.Timestamp, len(rows))
	for i := range rows {
		rows[i].record(s.mb, timestamp, s.statementCapabilities)
		start := rows[i].firstSeen
		if start.IsZero() || start.After(scrapeTime) {
			start = scrapeTime
		}
		startTimes[rows[i].key()] = pcommon.NewTimestampFromTime(start)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("mysql")
	resource.SetDbSystemName("mysql")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	metrics := querymetrics.AddAgentVersion(s.mb.Emit(), s.agentVersion)
	querymetrics.SetSumStartTimestamps(metrics, startTimes, "schema_name", "query_id")
	return metrics
}

func (r *mySQLStatementRow) record(
	mb *metadata.MetricsBuilder,
	timestamp pcommon.Timestamp,
	capabilities mysqlStatementCapabilities,
) {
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
	if capabilities.advancedDigestColumns {
		mb.RecordMysqlStmtP95DataPoint(timestamp, r.p95, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtP99DataPoint(timestamp, r.p99, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtMaxTotalMemoryDataPoint(timestamp, r.maxTotalMemory, r.queryID, queryText, r.schemaName)
	}
}

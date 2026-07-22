// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"database/sql"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mySQLStatementRow struct {
	queryID, queryText, schemaName                                        string
	queryTextOversized                                                    bool
	execCount, runTime, lockTime, rowsExamined, rowsSent, rowsAffected    int64
	errors, warnings, tmpDiskTables, tmpTables, sortMergePasses, sortRows int64
	noIndexUsed, noGoodIndexUsed, selectFullJoin, selectFullRangeJoin     int64
	selectRange, selectRangeCheck, selectScan, sortRange, sortScan        int64
	p95, p99                                                              float64
	maxTotalMemory                                                        int64
	querySampleText                                                       string
	querySampleTextOversized                                              bool
	runTimeDelta                                                          int64
}

type mySQLStatementKey struct {
	schemaName string
	queryID    string
}

func (r *mySQLStatementRow) scan(rows *sql.Rows, capabilities mysqlStatementCapabilities) error {
	destinations := []any{
		&r.queryID, &r.queryText, &r.schemaName, &r.execCount, &r.runTime, &r.lockTime,
		&r.rowsExamined, &r.rowsSent, &r.rowsAffected, &r.errors, &r.warnings,
		&r.tmpDiskTables, &r.tmpTables, &r.sortMergePasses, &r.sortRows,
		&r.noIndexUsed, &r.noGoodIndexUsed, &r.selectFullJoin, &r.selectFullRangeJoin,
		&r.selectRange, &r.selectRangeCheck, &r.selectScan, &r.sortRange, &r.sortScan,
	}
	if capabilities.digestExtendedColumns {
		destinations = append(destinations, &r.p95, &r.p99, &r.maxTotalMemory)
	}
	if capabilities.querySampleTextColumn {
		destinations = append(destinations, &r.querySampleText)
	}
	if err := rows.Scan(destinations...); err != nil {
		return err
	}
	if len(r.queryText) > querymetrics.MaxQueryTextBytes {
		r.queryText = querymetrics.LimitQueryText(r.queryText)
		r.queryTextOversized = true
	}
	if len(r.querySampleText) > querymetrics.MaxQueryTextBytes {
		r.querySampleText = ""
		r.querySampleTextOversized = true
	}
	return nil
}

func (r *mySQLStatementRow) key() mySQLStatementKey {
	return mySQLStatementKey{
		schemaName: r.schemaName,
		queryID:    r.queryID,
	}
}

func (r *mySQLStatementRow) record(
	mb *metadata.MetricsBuilder,
	timestamp pcommon.Timestamp,
	capabilities mysqlStatementCapabilities,
) {
	queryText := querymetrics.LimitQueryText(strings.TrimSpace(r.queryText))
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
	if capabilities.digestExtendedColumns {
		mb.RecordMysqlStmtP95DataPoint(timestamp, r.p95, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtP99DataPoint(timestamp, r.p99, r.queryID, queryText, r.schemaName)
		mb.RecordMysqlStmtMaxTotalMemoryDataPoint(timestamp, r.maxTotalMemory, r.queryID, queryText, r.schemaName)
	}
}

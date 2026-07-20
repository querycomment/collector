// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"database/sql"
)

type mySQLStatementRow struct {
	queryID, queryText, schemaName                                        string
	execCount, runTime, lockTime, rowsExamined, rowsSent, rowsAffected    int64
	errors, warnings, tmpDiskTables, tmpTables, sortMergePasses, sortRows int64
	noIndexUsed, noGoodIndexUsed, selectFullJoin, selectFullRangeJoin     int64
	selectRange, selectRangeCheck, selectScan, sortRange, sortScan        int64
	p95, p99                                                              float64
	maxTotalMemory                                                        int64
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
	if capabilities.mysql8DigestColumns {
		destinations = append(destinations, &r.p95, &r.p99, &r.maxTotalMemory)
	}
	return rows.Scan(destinations...)
}

func (r *mySQLStatementRow) key() mySQLStatementKey {
	return mySQLStatementKey{
		schemaName: r.schemaName,
		queryID:    r.queryID,
	}
}

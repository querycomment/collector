// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"database/sql"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

type mySQLStatementRow struct {
	queryID, queryText, schemaName                                        string
	queryTextOversized                                                    bool
	firstSeen                                                             time.Time
	execCount, runTime, lockTime, rowsExamined, rowsSent, rowsAffected    int64
	errors, warnings, tmpDiskTables, tmpTables, sortMergePasses, sortRows int64
	noIndexUsed, noGoodIndexUsed, selectFullJoin, selectFullRangeJoin     int64
	selectRange, selectRangeCheck, selectScan, sortRange, sortScan        int64
	p95, p99                                                              float64
	maxTotalMemory                                                        int64
	querySampleText                                                       string
	querySampleTextOversized                                              bool
	runTimeDelta, execCountDelta                                          int64
}

func (r *mySQLStatementRow) scan(rows *sql.Rows, capabilities mysqlStatementCapabilities) error {
	destinations := []any{
		&r.queryID, &r.queryText, &r.queryTextOversized, &r.schemaName, &r.firstSeen,
		&r.execCount, &r.runTime, &r.lockTime,
		&r.rowsExamined, &r.rowsSent, &r.rowsAffected, &r.errors, &r.warnings,
		&r.tmpDiskTables, &r.tmpTables, &r.sortMergePasses, &r.sortRows,
		&r.noIndexUsed, &r.noGoodIndexUsed, &r.selectFullJoin, &r.selectFullRangeJoin,
		&r.selectRange, &r.selectRangeCheck, &r.selectScan, &r.sortRange, &r.sortScan,
	}
	if capabilities.advancedDigestColumns {
		destinations = append(destinations, &r.p95, &r.p99, &r.maxTotalMemory)
	}
	if capabilities.querySampleTextColumn {
		destinations = append(destinations, &r.querySampleText, &r.querySampleTextOversized)
	}
	if err := rows.Scan(destinations...); err != nil {
		return err
	}
	// Keep a driver-independent defensive check in addition to the SQL-side
	// CASE expressions. This also protects alternate servers and test doubles
	// that return a value inconsistent with the oversized marker.
	if len(r.queryText) > querymetrics.MaxQueryTextBytes {
		r.queryText = ""
		r.queryTextOversized = true
	}
	if len(r.querySampleText) > querymetrics.MaxQueryTextBytes {
		r.querySampleText = ""
		r.querySampleTextOversized = true
	}
	return nil
}

func (r *mySQLStatementRow) key() string {
	return r.schemaName + "\x00" + r.queryID
}

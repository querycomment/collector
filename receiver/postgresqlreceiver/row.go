// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"database/sql"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

type postgresStatementRow struct {
	postgresQueryID, queryID, queryText, rawQueryText, databaseName, roleName string
	databaseID, userID                                                        int64
	calls, rows, sharedHit, sharedRead, sharedDirtied, sharedWritten          int64
	tempRead, tempWritten, walRecords, walBytes                               int64
	totalTime, meanTime, minTime, maxTime, stddevTime, readTime, writeTime    float64
	totalTimeDelta                                                            float64
}

type postgresStatementKey struct {
	postgresQueryID string
	databaseID      int64
	userID          int64
}

func (r *postgresStatementRow) scan(rows *sql.Rows, capabilities postgresStatementCapabilities) error {
	dest := []any{
		&r.postgresQueryID, &r.databaseID, &r.userID, &r.databaseName, &r.roleName,
		&r.calls, &r.totalTime, &r.meanTime, &r.minTime, &r.maxTime, &r.stddevTime,
		&r.rows, &r.sharedHit, &r.sharedRead, &r.sharedDirtied, &r.sharedWritten,
		&r.tempRead, &r.tempWritten,
	}
	if capabilities.WALStats {
		dest = append(dest, &r.walRecords, &r.walBytes)
	}
	dest = append(dest, &r.readTime, &r.writeTime)
	return rows.Scan(dest...)
}

func (r *postgresStatementRow) key() postgresStatementKey {
	return postgresStatementKey{
		postgresQueryID: r.postgresQueryID,
		databaseID:      r.databaseID,
		userID:          r.userID,
	}
}

func (r *postgresStatementRow) record(
	mb *metadata.MetricsBuilder,
	timestamp pcommon.Timestamp,
	capabilities postgresStatementCapabilities,
) {
	mb.RecordPostgresqlStmtCallsDataPoint(timestamp, r.calls, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTotalExecTimeDataPoint(timestamp, r.totalTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMeanExecTimeDataPoint(timestamp, r.meanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMinExecTimeDataPoint(timestamp, r.minTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtMaxExecTimeDataPoint(timestamp, r.maxTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtStddevExecTimeDataPoint(timestamp, r.stddevTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtRowsDataPoint(timestamp, r.rows, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksHitDataPoint(timestamp, r.sharedHit, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksReadDataPoint(timestamp, r.sharedRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksDirtiedDataPoint(timestamp, r.sharedDirtied, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksWrittenDataPoint(timestamp, r.sharedWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksReadDataPoint(timestamp, r.tempRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksWrittenDataPoint(timestamp, r.tempWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	if capabilities.WALStats {
		mb.RecordPostgresqlStmtWalRecordsDataPoint(timestamp, r.walRecords, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtWalBytesDataPoint(timestamp, r.walBytes, r.queryID, r.queryText, r.databaseName, r.roleName)
	}
	mb.RecordPostgresqlStmtBlkReadTimeDataPoint(timestamp, r.readTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtBlkWriteTimeDataPoint(timestamp, r.writeTime, r.queryID, r.queryText, r.databaseName, r.roleName)
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

func (s *postgresScraper) buildStatementMetrics(rows []postgresStatementRow, scrapeTime time.Time) pmetric.Metrics {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	startTimes := make(map[string]pcommon.Timestamp, len(rows))
	for i := range rows {
		row := &rows[i]
		row.record(s.mb, timestamp, s.statementCapabilities)
		startTimes[row.metricKey()] = pcommon.NewTimestampFromTime(row.startTime)
	}
	resource := s.mb.NewResourceBuilder()
	resource.SetDbSystem("postgresql")
	resource.SetDbSystemName("postgresql")
	s.mb.EmitForResource(metadata.WithResource(resource.Emit()))
	metrics := querymetrics.AddAgentVersion(s.mb.Emit(), s.agentVersion)
	querymetrics.SetSumStartTimestamps(metrics, startTimes, "database_name", "role_name", "query_id")
	return metrics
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
	if capabilities.PlanningStats {
		mb.RecordPostgresqlStmtTotalPlanTimeDataPoint(timestamp, r.totalPlanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtMeanPlanTimeDataPoint(timestamp, r.meanPlanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtMinPlanTimeDataPoint(timestamp, r.minPlanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtMaxPlanTimeDataPoint(timestamp, r.maxPlanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
		mb.RecordPostgresqlStmtStddevPlanTimeDataPoint(timestamp, r.stddevPlanTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	}
	mb.RecordPostgresqlStmtRowsDataPoint(timestamp, r.rows, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksHitDataPoint(timestamp, r.sharedHit, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksReadDataPoint(timestamp, r.sharedRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksDirtiedDataPoint(timestamp, r.sharedDirtied, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtSharedBlksWrittenDataPoint(timestamp, r.sharedWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtLocalBlksHitDataPoint(timestamp, r.localHit, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtLocalBlksReadDataPoint(timestamp, r.localRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtLocalBlksDirtiedDataPoint(timestamp, r.localDirtied, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtLocalBlksWrittenDataPoint(timestamp, r.localWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksReadDataPoint(timestamp, r.tempRead, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtTempBlksWrittenDataPoint(timestamp, r.tempWritten, r.queryID, r.queryText, r.databaseName, r.roleName)
	if capabilities.WALStats {
		mb.RecordPostgresqlStmtWalRecordsDataPoint(timestamp, r.walRecords, r.queryID, r.queryText, r.databaseName, r.roleName)
		if capabilities.WALFPI {
			mb.RecordPostgresqlStmtWalFpiDataPoint(timestamp, r.walFPI, r.queryID, r.queryText, r.databaseName, r.roleName)
		}
		mb.RecordPostgresqlStmtWalBytesDataPoint(timestamp, r.walBytes, r.queryID, r.queryText, r.databaseName, r.roleName)
	}
	mb.RecordPostgresqlStmtBlkReadTimeDataPoint(timestamp, r.readTime, r.queryID, r.queryText, r.databaseName, r.roleName)
	mb.RecordPostgresqlStmtBlkWriteTimeDataPoint(timestamp, r.writeTime, r.queryID, r.queryText, r.databaseName, r.roleName)
}

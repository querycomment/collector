// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type postgresStatementRow struct {
	postgresQueryID, queryID, queryText, rawQueryText, databaseName, roleName string
	databaseID, userID                                                        int64
	calls, rows, sharedHit, sharedRead, sharedDirtied, sharedWritten          int64
	localHit, localRead, localDirtied, localWritten, tempRead, tempWritten    int64
	walRecords, walFPI, walBytes                                              int64
	totalTime, meanTime, minTime, maxTime, stddevTime                         float64
	totalPlanTime, meanPlanTime, minPlanTime, maxPlanTime, stddevPlanTime     float64
	readTime, writeTime, totalTimeDelta                                       float64
	callsDelta                                                                int64
	planEligible                                                              bool
	startTime                                                                 time.Time
}

func (r *postgresStatementRow) scan(rows *sql.Rows, capabilities postgresStatementCapabilities) error {
	dest := []any{
		&r.postgresQueryID, &r.databaseID, &r.userID, &r.databaseName, &r.roleName,
		&r.calls, &r.totalTime, &r.meanTime, &r.minTime, &r.maxTime, &r.stddevTime,
	}
	if capabilities.PlanningStats {
		dest = append(dest, &r.totalPlanTime, &r.meanPlanTime, &r.minPlanTime, &r.maxPlanTime, &r.stddevPlanTime)
	}
	dest = append(dest,
		&r.rows, &r.sharedHit, &r.sharedRead, &r.sharedDirtied, &r.sharedWritten,
		&r.localHit, &r.localRead, &r.localDirtied, &r.localWritten,
		&r.tempRead, &r.tempWritten,
	)
	if capabilities.WALStats {
		dest = append(dest, &r.walRecords)
		if capabilities.WALFPI {
			dest = append(dest, &r.walFPI)
		}
		dest = append(dest, &r.walBytes)
	}
	dest = append(dest, &r.readTime, &r.writeTime)
	if err := rows.Scan(dest...); err != nil {
		return err
	}
	r.queryText = strings.TrimSpace(r.queryText)
	return nil
}

func (r *postgresStatementRow) key() string {
	return fmt.Sprintf("%s\x00%d\x00%d", r.postgresQueryID, r.databaseID, r.userID)
}

func (r *postgresStatementRow) metricKey() string {
	return r.databaseName + "\x00" + r.roleName + "\x00" + r.queryID
}

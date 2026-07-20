// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

type sqlServerStatementRow struct {
	rawQueryHash, rawQueryPlanHash, planHandle   []byte
	queryID, queryHash, queryPlanHash, queryText string
	databaseName                                 string
	databaseID                                   int64
	creationTime                                 time.Time
	values                                       []int64 // one per sqlServerStatementQuery.fields, in order
	cumulativeValues                             []int64
	deltas                                       []int64
	elapsedDelta, executionDelta                 int64
	startTime                                    time.Time
	normalized                                   bool
	queryTextOversized                           bool
	suppressMetrics                              bool
}

func (r *sqlServerStatementRow) scan(rows *sql.Rows, fieldCount int) error {
	r.values = make([]int64, fieldCount)
	dest := make([]any, 0, fieldCount+8)
	dest = append(
		dest,
		&r.rawQueryHash,
		&r.rawQueryPlanHash,
		&r.planHandle,
		&r.databaseID,
		&r.queryText,
		&r.queryTextOversized,
		&r.databaseName,
		&r.creationTime,
	)
	for i := range r.values {
		dest = append(dest, &r.values[i])
	}
	if err := rows.Scan(dest...); err != nil {
		return err
	}
	if len(r.queryText) > querymetrics.MaxQueryTextBytes {
		r.queryText = ""
		r.queryTextOversized = true
	}
	return nil
}

func (r *sqlServerStatementRow) key() string {
	key := fmt.Sprintf("%d\x00%s\x00%s", r.databaseID, r.rawQueryHash, r.rawQueryPlanHash)
	if r.databaseID == 0 {
		// A missing/hidden dbid must not merge otherwise-identical statements
		// from different databases. plan_handle is the native discriminator used
		// by the server-side grouping for this explicit unknown-database scope.
		key += "\x00" + string(r.planHandle)
	}
	return key
}

func (r *sqlServerStatementRow) metricKey() string {
	return r.databaseName + "\x00" + r.queryHash + "\x00" + r.queryPlanHash
}

func (r *sqlServerStatementRow) successPlanCacheKey() string {
	key := r.key()
	if len(r.rawQueryPlanHash) == 0 {
		key += "\x00" + string(r.planHandle)
	}
	return key
}

func (r *sqlServerStatementRow) failurePlanCacheKey() string {
	return r.successPlanCacheKey() + "\x00" + string(r.planHandle)
}

func (r *sqlServerStatementRow) deltaFor(query sqlServerStatementQuery, field string) (int64, bool) {
	position := slices.Index(query.fields, field)
	if position < 0 || position >= len(r.deltas) {
		return 0, false
	}
	return r.deltas[position], true
}

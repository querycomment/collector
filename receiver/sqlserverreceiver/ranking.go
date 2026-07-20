// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"cmp"
	"slices"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

const (
	sqlServerStatementStateTTL        = time.Hour
	maxSQLServerStatementStateEntries = 100_000
)

type sqlServerStatementState struct {
	values       []int64
	baseline     []int64
	creationTime time.Time
	startTime    time.Time
	lastSeen     time.Time
}

// selectStatementRows updates every candidate before returning the interval's
// top statements. First observations and resets establish a new baseline and
// are not eligible for plan collection.
func (s *sqlServerScraper) selectStatementRows(rows []sqlServerStatementRow, now time.Time) []sqlServerStatementRow {
	s.rankByElapsedTimeDelta(rows, now)
	return rows[:min(s.cfg.QueryMetrics.Limit, len(rows))]
}

// rankByElapsedTimeDelta records every candidate before sorting. A decrease in
// any cumulative field or a changed group creation time is treated as a reset;
// the new value is a baseline rather than interval work.
func (s *sqlServerScraper) rankByElapsedTimeDelta(rows []sqlServerStatementRow, now time.Time) {
	querymetrics.PruneState(s.state, now, sqlServerStatementStateTTL, maxSQLServerStatementStateEntries, func(state sqlServerStatementState) time.Time {
		return state.lastSeen
	})
	for i := range rows {
		row := &rows[i]
		key := row.key()
		row.elapsedDelta = 0
		row.executionDelta = 0
		row.suppressMetrics = false
		creationStartKnown := !row.creationTime.IsZero() && !row.creationTime.After(now)
		row.startTime = row.creationTime
		if !creationStartKnown {
			row.startTime = now
		}
		row.deltas = make([]int64, len(row.values))
		row.cumulativeValues = slices.Clone(row.values)
		baseline := make([]int64, len(row.values))

		if previous, ok := s.state[key]; ok {
			if !statementCountersReset(previous, row) {
				row.startTime = previous.startTime
				if len(previous.baseline) == len(row.values) {
					copy(baseline, previous.baseline)
				}
				for field := range row.values {
					row.deltas[field] = row.values[field] - previous.values[field]
					row.cumulativeValues[field] = row.values[field] - baseline[field]
				}
				row.elapsedDelta = row.deltas[s.statementQuery.elapsed]
				row.executionDelta = row.deltas[s.statementQuery.executions]
			} else if previous.creationTime.Equal(row.creationTime) {
				// A counter decrease without a new plan-cache creation time is an
				// observable reset whose exact server-side time is unavailable. Do
				// not emit a nonzero cumulative point with a zero-length epoch; the
				// updated baseline will be emitted on the next successful snapshot.
				row.startTime = now
				row.suppressMetrics = true
				copy(baseline, row.values)
				clear(row.cumulativeValues)
			} else if !creationStartKnown {
				// A new cache epoch whose server timestamp is unavailable or ahead
				// of the collector clock is also baselined at observation time.
				row.suppressMetrics = true
				copy(baseline, row.values)
				clear(row.cumulativeValues)
			}
		} else if !creationStartKnown {
			row.suppressMetrics = true
			copy(baseline, row.values)
			clear(row.cumulativeValues)
		}

		s.state[key] = sqlServerStatementState{
			values:       slices.Clone(row.values),
			baseline:     baseline,
			creationTime: row.creationTime,
			startTime:    row.startTime,
			lastSeen:     now,
		}
	}
	querymetrics.PruneState(s.state, now, 0, maxSQLServerStatementStateEntries, func(state sqlServerStatementState) time.Time {
		return state.lastSeen
	})
	slices.SortStableFunc(rows, func(a, b sqlServerStatementRow) int {
		if byDelta := cmp.Compare(b.elapsedDelta, a.elapsedDelta); byDelta != 0 {
			return byDelta
		}
		return cmp.Compare(a.key(), b.key())
	})
}

func statementCountersReset(previous sqlServerStatementState, row *sqlServerStatementRow) bool {
	if len(previous.values) != len(row.values) || !previous.creationTime.Equal(row.creationTime) {
		return true
	}
	for i := range row.values {
		if row.values[i] < previous.values[i] {
			return true
		}
	}
	return false
}

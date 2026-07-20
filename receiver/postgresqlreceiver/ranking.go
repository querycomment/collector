// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"cmp"
	"slices"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

const maxPostgresStatementStates = 100_000

type postgresStatementState struct {
	totalTime float64
	calls     int64
	startTime time.Time
	lastSeen  time.Time
}

// selectStatementRows records every row for the next snapshot, then
// returns the configured number of statements that did work since the prior scrape.
func (s *postgresScraper) selectStatementRows(rows []postgresStatementRow, now time.Time) []postgresStatementRow {
	for i := range rows {
		row := &rows[i]
		key := row.key()
		row.totalTimeDelta = row.totalTime
		row.startTime = now
		if previous, ok := s.state[key]; ok {
			row.totalTimeDelta = 0
			if row.totalTime >= previous.totalTime && row.calls >= previous.calls {
				row.totalTimeDelta = row.totalTime - previous.totalTime
				row.callsDelta = row.calls - previous.calls
				row.planEligible = row.totalTimeDelta > 0 && row.callsDelta > 0
				row.startTime = previous.startTime
			}
		}
		s.state[key] = postgresStatementState{
			totalTime: row.totalTime,
			calls:     row.calls,
			startTime: row.startTime,
			lastSeen:  now,
		}
	}
	querymetrics.PruneState(s.state, now, time.Hour, maxPostgresStatementStates, func(state postgresStatementState) time.Time {
		return state.lastSeen
	})
	slices.SortStableFunc(rows, func(a, b postgresStatementRow) int {
		if byDelta := cmp.Compare(b.totalTimeDelta, a.totalTimeDelta); byDelta != 0 {
			return byDelta
		}
		if byTotal := cmp.Compare(b.totalTime, a.totalTime); byTotal != 0 {
			return byTotal
		}
		return cmp.Compare(a.key(), b.key())
	})
	activeEnd := slices.IndexFunc(rows, func(row postgresStatementRow) bool {
		return row.totalTimeDelta <= 0
	})
	if activeEnd < 0 {
		activeEnd = len(rows)
	}
	return rows[:min(s.cfg.QueryMetrics.Limit, activeEnd)]
}

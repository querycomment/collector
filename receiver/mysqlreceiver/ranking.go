// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"cmp"
	"slices"
	"time"

	"github.com/querycomment/collector/internal/querymetrics"
)

const maxMySQLStatementStates = 100_000

type mySQLStatementState struct {
	runTime   int64
	execCount int64
	firstSeen time.Time
	lastSeen  time.Time
}

// selectStatementRows updates every candidate before selecting the
// interval's most expensive statements. First observations and resets form a
// baseline and are never eligible for plan collection.
func (s *mySQLScraper) selectStatementRows(rows []mySQLStatementRow, now time.Time) []mySQLStatementRow {
	for i := range rows {
		row := &rows[i]
		if previous, ok := s.state[row.key()]; ok && previous.firstSeen.Equal(row.firstSeen) {
			if row.runTime >= previous.runTime {
				row.runTimeDelta = row.runTime - previous.runTime
			}
			if row.execCount >= previous.execCount {
				row.execCountDelta = row.execCount - previous.execCount
			}
		}
		s.state[row.key()] = mySQLStatementState{
			runTime:   row.runTime,
			execCount: row.execCount,
			firstSeen: row.firstSeen,
			lastSeen:  now,
		}
	}
	querymetrics.PruneState(s.state, now, time.Hour, maxMySQLStatementStates, func(state mySQLStatementState) time.Time {
		return state.lastSeen
	})
	slices.SortStableFunc(rows, func(a, b mySQLStatementRow) int {
		if byDelta := cmp.Compare(b.runTimeDelta, a.runTimeDelta); byDelta != 0 {
			return byDelta
		}
		if byTotal := cmp.Compare(b.runTime, a.runTime); byTotal != 0 {
			return byTotal
		}
		return cmp.Compare(a.key(), b.key())
	})
	return rows[:min(s.cfg.QueryMetrics.Limit, len(rows))]
}

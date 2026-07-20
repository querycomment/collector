// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"
)

func TestRankByTotalTimeDelta(t *testing.T) {
	scraper := newPostgresScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	now := time.Now()
	first := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_000),
		postgresStatement("new-work", 2, 100),
	}
	selected := scraper.selectStatementRows(first, now)
	require.Len(t, selected, 1)
	require.Equal(t, "old-heavy", selected[0].postgresQueryID)

	second := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
	}
	selected = scraper.selectStatementRows(second, now.Add(time.Minute))
	require.Len(t, selected, 1)
	require.Equal(t, "new-work", selected[0].postgresQueryID)

	unchanged := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
	}
	require.Empty(t, scraper.selectStatementRows(unchanged, now.Add(90*time.Second)))

	reset := []postgresStatementRow{postgresStatement("new-work", 2, 20)}
	reset[0].calls = 10
	resetAt := now.Add(2 * time.Minute)
	require.Empty(t, scraper.selectStatementRows(reset, resetAt))
	require.Equal(t, resetAt, scraper.state[reset[0].key()].startTime)

	// A reset must also be detected when calls decrease even if a coarse or
	// synthetic total-time value does not. Otherwise a monotonic calls series
	// would be exported with its old start timestamp after moving backwards.
	callsReset := []postgresStatementRow{postgresStatement("new-work", 2, 25)}
	callsReset[0].calls = 1
	callsResetAt := resetAt.Add(time.Minute)
	require.Empty(t, scraper.selectStatementRows(callsReset, callsResetAt))
	require.Equal(t, callsResetAt, scraper.state[callsReset[0].key()].startTime)
}

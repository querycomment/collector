// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"
)

func TestTopStatementsUseIntervalRunTimeAndUpdateEveryCandidate(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 1
	cfg.QueryMetrics.CandidateLimit = 3
	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	firstSeen := time.Unix(100, 0)

	first := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", firstSeen: firstSeen, runTime: 10},
		{queryID: "old-heavy", schemaName: "app", firstSeen: firstSeen, runTime: 1_000},
		{queryID: "outside-top", schemaName: "app", firstSeen: firstSeen, runTime: 500},
	}
	selected := scraper.selectStatementRows(first, time.Unix(200, 0))
	require.Equal(t, "old-heavy", selected[0].queryID)
	require.Len(t, scraper.state, 3)

	second := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", firstSeen: firstSeen, runTime: 510},
		{queryID: "old-heavy", schemaName: "app", firstSeen: firstSeen, runTime: 1_010},
		{queryID: "outside-top", schemaName: "app", firstSeen: firstSeen, runTime: 700},
	}
	selected = scraper.selectStatementRows(second, time.Unix(220, 0))
	require.Equal(t, "new-heavy", selected[0].queryID)
	require.Equal(t, int64(500), selected[0].runTimeDelta)

	reset := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", firstSeen: firstSeen.Add(time.Minute), runTime: 1},
		{queryID: "old-heavy", schemaName: "app", firstSeen: firstSeen, runTime: 1_020},
	}
	selected = scraper.selectStatementRows(reset, time.Unix(240, 0))
	require.Equal(t, "old-heavy", selected[0].queryID)
	require.Equal(t, int64(10), selected[0].runTimeDelta)
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"
)

func TestRankByElapsedTimeDelta(t *testing.T) {
	fields := []string{"execution_count", "total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now()

	first := []sqlServerStatementRow{
		statementRow("hash", "old-heavy", "app", 1_000),
		statementRow("hash", "new-work", "app", 100),
	}
	scraper.rankByElapsedTimeDelta(first, now)
	require.Zero(t, first[0].elapsedDelta)
	require.Zero(t, first[1].elapsedDelta)
	require.Len(t, scraper.state, 2)

	second := []sqlServerStatementRow{
		statementRowWithExecutions("hash", "old-heavy", "app", 2, 1_001),
		statementRowWithExecutions("hash", "new-work", "app", 2, 150),
	}
	scraper.rankByElapsedTimeDelta(second, now.Add(time.Minute))
	require.Equal(t, "new-work", string(second[0].rawQueryPlanHash))
	require.Equal(t, int64(50), second[0].elapsedDelta)
	require.Equal(t, int64(1), second[0].executionDelta)
}

func TestSelectStatementRowsUpdatesStateWhenLimitsMatch(t *testing.T) {
	fields := []string{"execution_count", "total_elapsed_time"}
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(2)}
	cfg.QueryMetrics.CandidateLimit = 2
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now()
	rows := []sqlServerStatementRow{
		statementRow("hash", "recent-first", "app", 1),
		statementRow("hash", "larger-total", "app", 10_000),
	}

	selected := scraper.selectStatementRows(rows, now)

	require.Len(t, selected, 2)
	require.Len(t, scraper.state, 2)
	require.Zero(t, selected[0].elapsedDelta)
	require.Zero(t, selected[1].elapsedDelta)
}

func TestRankByElapsedTimeDeltaTreatsShrunkenTotalsAsReset(t *testing.T) {
	fields := []string{"execution_count", "total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now().Truncate(time.Millisecond)

	first := []sqlServerStatementRow{
		statementRow("hash", "shrinking", "app", 10_000),
		statementRow("hash", "growing", "app", 100),
	}
	scraper.rankByElapsedTimeDelta(first, now)

	// A lower cumulative value establishes a fresh baseline instead of being
	// emitted as interval work with the old cumulative start timestamp.
	second := []sqlServerStatementRow{
		statementRowWithExecutions("hash", "shrinking", "app", 1, 6_000),
		statementRowWithExecutions("hash", "growing", "app", 2, 150),
	}
	resetTime := now.Add(time.Minute)
	scraper.rankByElapsedTimeDelta(second, resetTime)

	require.Equal(t, "growing", string(second[0].rawQueryPlanHash))
	require.Equal(t, int64(0), second[1].elapsedDelta)
	require.Equal(t, int64(6_000), scraper.state[second[1].key()].values[1])
	require.Equal(t, resetTime, scraper.state[second[1].key()].startTime)
}

func TestRankByElapsedTimeDeltaBaselinesReappearingAndRecompiledPlans(t *testing.T) {
	fields := []string{"execution_count", "total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)})
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now().Truncate(time.Millisecond)

	first := []sqlServerStatementRow{
		statementRow("query", "stale", "app", 100),
		statementRow("query", "recompiled", "app", 200),
	}
	scraper.rankByElapsedTimeDelta(first, now)

	recompiled := statementRowWithExecutions("query", "recompiled", "app", 2, 400)
	recompiled.creationTime = time.Unix(200, 0)
	recompiledRows := []sqlServerStatementRow{recompiled}
	scraper.rankByElapsedTimeDelta(recompiledRows, now.Add(time.Minute))
	require.Zero(t, recompiledRows[0].elapsedDelta)
	require.True(t, recompiled.creationTime.Equal(recompiledRows[0].startTime))

	reappearedRows := []sqlServerStatementRow{
		statementRowWithExecutions("query", "stale", "app", 2, 300),
	}
	scraper.rankByElapsedTimeDelta(reappearedRows, now.Add(sqlServerStatementStateTTL))
	require.Zero(t, reappearedRows[0].elapsedDelta)
	require.False(t, reappearedRows[0].startTime.IsZero())
}

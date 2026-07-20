// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestPostgresQueryTextLookupBoundsPayloadAndDatabase(t *testing.T) {
	require.Contains(t, postgresQueryTextLookup, "octet_length(pgss.query), 0) <= $4")
	require.Contains(t, postgresQueryTextLookup, "octet_length(pgss.query), 0) > $4")
	require.Contains(t, postgresQueryTextLookup, "database.datname = pg_catalog.current_database()")
}

func TestNormalizePostgresStatement(t *testing.T) {
	scraper := newPostgresScraper(receiver.Settings{}, &Config{})

	got, ok := scraper.normalize("SELECT * FROM users WHERE email = 'secret@example.com' AND id = 42")

	require.True(t, ok)
	require.NotContains(t, got, "secret@example.com")
	require.NotContains(t, got, "42")
	require.Contains(t, got, "users")
	require.Contains(t, got, "?")
}

func TestPostgresOversizedQueryTextIsBoundedAndNegativeCached(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	scraper.db = db

	first := []postgresStatementRow{postgresStatement("123", 2, 100)}
	first[0].planEligible = true
	mock.ExpectQuery(`(?s)WITH selected.*octet_length\(pgss.query\).*pg_catalog.current_database`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), querymetrics.MaxQueryTextBytes).
		WillReturnRows(postgresOversizedQueryTextRows())
	scraper.enrichStatementTexts(context.Background(), first, true)
	require.Empty(t, first[0].queryText)
	require.False(t, first[0].planEligible)
	_, failed := scraper.planFailureCache.Get(first[0].key())
	require.True(t, failed)
	cached, ok := scraper.queryTextCache.Get(first[0].key())
	require.True(t, ok)
	require.Empty(t, cached)

	// A deterministic oversize failure must not refetch or reprocess the same
	// raw statement on every collection interval.
	second := []postgresStatementRow{postgresStatement("123", 2, 200)}
	second[0].planEligible = true
	scraper.enrichStatementTexts(context.Background(), second, true)
	require.Empty(t, second[0].queryText)
	require.False(t, second[0].planEligible)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresUnavailableQueryTextIsNegativeCached(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	scraper.db = db

	first := []postgresStatementRow{postgresStatement("123", 2, 100)}
	first[0].planEligible = true
	mock.ExpectQuery(`(?s)WITH selected.*FROM pg_stat_statements`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), querymetrics.MaxQueryTextBytes).
		WillReturnRows(postgresQueryTextRows(""))
	scraper.enrichStatementTexts(context.Background(), first, true)
	require.Empty(t, first[0].queryText)
	require.False(t, first[0].planEligible)
	_, failed := scraper.planFailureCache.Get(first[0].key())
	require.True(t, failed)

	second := []postgresStatementRow{postgresStatement("123", 2, 200)}
	second[0].planEligible = true
	scraper.enrichStatementTexts(context.Background(), second, true)
	require.False(t, second[0].planEligible, "cached unavailable text must not be fetched repeatedly")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresCachedNormalizationIsRevalidatedAgainstPlanText(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	scraper.db = db

	row := postgresStatement("123", 2, 100)
	row.planEligible = true
	scraper.queryTextCache.Add(row.key(), "SELECT * FROM stale_table")
	rows := []postgresStatementRow{row}
	mock.ExpectQuery(`(?s)WITH selected.*FROM pg_stat_statements`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), querymetrics.MaxQueryTextBytes).
		WillReturnRows(postgresQueryTextRows("SELECT * FROM current_table WHERE id = $1"))

	scraper.enrichStatementTexts(context.Background(), rows, true)
	require.Equal(t, "SELECT * FROM current_table WHERE id = ?", rows[0].queryText)
	require.Equal(t, "SELECT * FROM current_table WHERE id = $1", rows[0].rawQueryText)
	cached, ok := scraper.queryTextCache.Get(row.key())
	require.True(t, ok)
	require.Equal(t, rows[0].queryText, cached)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

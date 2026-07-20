// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestMySQLVersionSupportsQuerySampleText(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.2", supported: false},
		{version: "8.0.3", supported: true},
		{version: "8.4.0", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsQuerySampleText(test.version))
		})
	}
}

func TestMySQLVersionSupportsAdvancedDigest(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.30", supported: false},
		{version: "8.0.31", supported: true},
		{version: "8.4.0", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
		{version: "unknown", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsAdvancedDigest(test.version))
		})
	}
}

func TestMySQLVersionSupportsExplainInto(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.37", supported: false},
		{version: "8.1.0", supported: true},
		{version: "8.4.0", supported: true},
		{version: "9.0.1", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
		{version: "unknown", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsExplainInto(test.version))
		})
	}
}

func TestDiscoverMySQLDigestCapabilitiesUsesActualColumns(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery("(?s)FROM information_schema.COLUMNS.*events_statements_summary_by_digest").
		WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME"}).
			AddRow("quantile_95").
			AddRow("QUANTILE_99").
			AddRow("MAX_TOTAL_MEMORY").
			AddRow("QUERY_SAMPLE_TEXT"))

	capabilities, err := discoverMySQLDigestCapabilities(context.Background(), db)
	require.NoError(t, err)
	require.True(t, capabilities.advancedDigestColumns)
	require.True(t, capabilities.querySampleTextColumn)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

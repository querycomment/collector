// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQLStatementCapabilitiesForVersion(t *testing.T) {
	for _, test := range []struct {
		version               string
		digestExtendedColumns bool
		querySampleTextColumn bool
	}{
		{version: "8.0.2", digestExtendedColumns: false, querySampleTextColumn: false},
		{version: "8.0.3", digestExtendedColumns: false, querySampleTextColumn: true},
		{version: "8.0.30", digestExtendedColumns: false, querySampleTextColumn: true},
		{version: "8.0.31", digestExtendedColumns: true, querySampleTextColumn: true},
		{version: "8.4.0", digestExtendedColumns: true, querySampleTextColumn: true},
		{version: "10.11.6-MariaDB", digestExtendedColumns: false, querySampleTextColumn: false},
		{version: "unknown", digestExtendedColumns: false, querySampleTextColumn: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			capabilities := mysqlStatementCapabilitiesForVersion(test.version)
			require.Equal(t, test.digestExtendedColumns, capabilities.digestExtendedColumns)
			require.Equal(t, test.querySampleTextColumn, capabilities.querySampleTextColumn)
		})
	}
}

func TestMySQLVersionSupportsQuerySampleText(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.2", supported: false},
		{version: "8.0.3", supported: true},
		{version: "8.0.37", supported: true},
		{version: "8.4.0", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsQuerySampleText(test.version))
		})
	}
}

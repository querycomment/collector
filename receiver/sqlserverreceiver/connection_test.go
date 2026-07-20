// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"testing"

	"github.com/microsoft/go-mssqldb/msdsn"
	"github.com/stretchr/testify/require"
)

func TestSQLServerDSNUsesURLBoundariesForDiscreteCredentials(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Server = "2001:db8::1"
	cfg.Port = 1433
	cfg.Username = `domain\user;app name=spoof@example.com`
	cfg.Password = `pa;ss}{word/?#@\;encrypt=disable`

	dsn := sqlServerDSN(cfg)
	parsed, err := msdsn.Parse(dsn)
	require.NoError(t, err)
	require.Equal(t, cfg.Server, parsed.Host)
	require.Equal(t, uint64(cfg.Port), parsed.Port)
	require.Equal(t, cfg.Username, parsed.User)
	require.Equal(t, string(cfg.Password), parsed.Password)
	require.NotContains(t, parsed.Parameters, msdsn.Encrypt)
	require.NotContains(t, parsed.Parameters, msdsn.AppName)
}

func TestSQLServerDSNPreservesSuppliedDatasource(t *testing.T) {
	want := "sqlserver://querycomment:p%40ss@database.example.com:1433?database=app&encrypt=true"
	cfg := createDefaultConfig().(*Config)
	cfg.DataSource = want
	cfg.Server = "ignored.example.com"
	cfg.Port = 1444
	cfg.Username = "ignored"
	cfg.Password = "ignored;encrypt=disable"

	require.Equal(t, want, sqlServerDSN(cfg))

	validConfig := createDefaultConfig().(*Config)
	validConfig.DataSource = want
	require.Equal(t, want, sqlServerUpstreamConfig(validConfig).DataSource)
	require.Equal(t, want, sqlServerUpstreamLogsConfig(validConfig).DataSource)
}

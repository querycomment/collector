// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"testing"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/receiver"
)

func TestMySQLDSNUsesReceiverConnection(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:3306"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("p@ss word")
	cfg.Database = "app"
	cfg.TLS.Insecure = true

	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	dsn, err := scraper.mySQLDSN(context.Background())
	require.NoError(t, err)
	parsed, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	require.Equal(t, "querycomment", parsed.User)
	require.Equal(t, "p@ss word", parsed.Passwd)
	require.Equal(t, "app", parsed.DBName)
	require.True(t, parsed.ParseTime)
}

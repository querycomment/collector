// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/config/configopaque"
)

func TestPostgresDSNUsesReceiverConnection(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:5432"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("p@ss word")
	cfg.Databases = []string{"app"}
	cfg.Insecure = false
	cfg.InsecureSkipVerify = false

	dsn, err := postgresDSN(cfg)
	require.NoError(t, err)
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Equal(t, "querycomment", parsed.User.Username())
	password, ok := parsed.User.Password()
	require.True(t, ok)
	require.Equal(t, "p@ss word", password)
	require.Equal(t, "verify-full", parsed.Query().Get("sslmode"))
}

func TestPostgresDSNUsesUnixSocketTransport(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "var/run/postgresql:5432"
	cfg.Transport = confignet.TransportTypeUnix
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("password")
	cfg.Databases = []string{"app"}
	cfg.Insecure = true

	dsn, err := postgresDSN(cfg)
	require.NoError(t, err)
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Empty(t, parsed.Hostname())
	require.Equal(t, "/var/run/postgresql", parsed.Query().Get("host"))
	require.Equal(t, "5432", parsed.Query().Get("port"))
	require.Equal(t, "disable", parsed.Query().Get("sslmode"))
}

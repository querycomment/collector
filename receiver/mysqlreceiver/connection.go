// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

var tlsConfigCounter atomic.Uint64

func (s *mySQLScraper) mySQLDSN(ctx context.Context) (string, error) {
	driverConfig := mysql.NewConfig()
	driverConfig.Net = string(s.cfg.Transport)
	driverConfig.Addr = s.cfg.Endpoint
	driverConfig.User = s.cfg.Username
	driverConfig.Passwd = string(s.cfg.Password)
	driverConfig.DBName = s.cfg.Database
	driverConfig.ParseTime = true
	driverConfig.Timeout = 5 * time.Second
	driverConfig.AllowNativePasswords = s.cfg.AllowNativePasswords

	if !s.cfg.TLS.Insecure {
		tlsConfig, err := s.cfg.TLS.LoadTLSConfig(ctx)
		if err != nil {
			return "", fmt.Errorf("load MySQL TLS config: %w", err)
		}
		s.tlsName = fmt.Sprintf("querycomment-%d", tlsConfigCounter.Add(1))
		if err := mysql.RegisterTLSConfig(s.tlsName, tlsConfig); err != nil {
			return "", fmt.Errorf("register MySQL TLS config: %w", err)
		}
		driverConfig.TLSConfig = s.tlsName
	}
	return driverConfig.FormatDSN(), nil
}

func (s *mySQLScraper) deregisterTLS() {
	if s.tlsName == "" {
		return
	}
	mysql.DeregisterTLSConfig(s.tlsName)
	s.tlsName = ""
}

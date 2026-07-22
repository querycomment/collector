// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package config_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestDatabaseConfigsRequireReceiverServiceName(t *testing.T) {
	for _, test := range []struct {
		file     string
		receiver string
	}{
		{file: "mysql.yaml", receiver: "mysql"},
		{file: "postgresql.yaml", receiver: "postgresql"},
		{file: "sqlserver.yaml", receiver: "sqlserver"},
	} {
		t.Run(test.file, func(t *testing.T) {
			cfg := readConfig(t, test.file)

			receiver, ok := cfg.Receivers[test.receiver]
			require.True(t, ok)
			require.Equal(t, "${env:QC_SERVICE_NAME}", receiver["service_name"])
		})
	}
}

func TestDatabaseConfigsDoNotUseProcessorForDatabaseIdentity(t *testing.T) {
	for _, file := range []string{"mysql.yaml", "postgresql.yaml", "sqlserver.yaml"} {
		t.Run(file, func(t *testing.T) {
			cfg := readConfig(t, file)
			require.NotContains(t, cfg.Processors, "resource/database")

			for _, processor := range cfg.Processors {
				for _, attribute := range processor.Attributes {
					require.NotContains(t, map[string]struct{}{
						"service.name":                   {},
						"db.system":                      {},
						"db.system.name":                 {},
						"querycomment.collector.version": {},
					}, attribute.Key)
				}
			}
		})
	}
}

type configFile struct {
	Receivers  map[string]map[string]any `yaml:"receivers"`
	Processors map[string]processor      `yaml:"processors"`
}

type processor struct {
	Attributes []processorAttribute `yaml:"attributes"`
}

type processorAttribute struct {
	Key string `yaml:"key"`
}

func readConfig(t *testing.T, path string) configFile {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)

	var cfg configFile
	require.NoError(t, yaml.Unmarshal(data, &cfg))
	return cfg
}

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
		{file: "mysql.yaml", receiver: "qc_mysql"},
		{file: "postgresql.yaml", receiver: "qc_postgresql"},
		{file: "sqlserver.yaml", receiver: "qc_sqlserver"},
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
						"querycomment.collector.version": {},
					}, attribute.Key)
				}
			}
		})
	}
}

func TestPostgresConfigWiresExplainPlanLogs(t *testing.T) {
	for _, file := range []string{"postgresql.yaml", "../testdata/postgresql.yaml"} {
		t.Run(file, func(t *testing.T) {
			cfg := readConfig(t, file)

			queryMetrics := cfg.Receivers["qc_postgresql"]["query_metrics"].(map[string]any)
			explainPlans := queryMetrics["explain_plans"].(map[string]any)
			require.Contains(t, explainPlans, "enabled")
			require.Contains(t, explainPlans, "collection_interval")
			require.Contains(t, cfg.Service.Pipelines["logs"].Receivers, "qc_postgresql")
		})
	}
}

func TestMySQLConfigWiresExplainPlanLogs(t *testing.T) {
	for _, file := range []string{"mysql.yaml", "../testdata/mysql.yaml"} {
		t.Run(file, func(t *testing.T) {
			cfg := readConfig(t, file)

			queryMetrics := cfg.Receivers["qc_mysql"]["query_metrics"].(map[string]any)
			explainPlans := queryMetrics["explain_plans"].(map[string]any)
			require.Contains(t, explainPlans, "enabled")
			require.Contains(t, explainPlans, "collection_interval")
			require.Contains(t, cfg.Service.Pipelines["logs"].Receivers, "qc_mysql")
		})
	}
}

type configFile struct {
	Receivers  map[string]map[string]any `yaml:"receivers"`
	Processors map[string]processor      `yaml:"processors"`
	Service    serviceConfig             `yaml:"service"`
}

type serviceConfig struct {
	Pipelines map[string]pipeline `yaml:"pipelines"`
}

type pipeline struct {
	Receivers []string `yaml:"receivers"`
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

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
)

func TestSetDatabaseResourceAttributes(t *testing.T) {
	attributes := pcommon.NewMap()
	attributes.PutStr("existing", "value")
	attributes.PutStr(ServiceNameAttribute, "old-service")
	attributes.PutStr(DatabaseSystemAttribute, "old-system")

	SetDatabaseResourceAttributes(attributes, "mysql", "mysql-primary", receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	})

	require.Equal(t, "value", attributes.AsRaw()["existing"])
	require.Equal(t, "mysql-primary", attributes.AsRaw()[ServiceNameAttribute])
	require.Equal(t, "mysql", attributes.AsRaw()[DatabaseSystemAttribute])
	require.Equal(t, "mysql", attributes.AsRaw()[DatabaseSystemNameAttribute])
	require.Equal(t, "0.1.1", attributes.AsRaw()[CollectorVersionAttribute])
}

func TestResourceMetricsConsumerSetsDatabaseAttributes(t *testing.T) {
	sink := &consumertest.MetricsSink{}
	wrapped := NewResourceMetricsConsumer(sink, "mysql", "mysql-primary", receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	})

	require.Equal(t, consumer.Capabilities{MutatesData: true}, wrapped.Capabilities())

	metrics := pmetric.NewMetrics()
	attributes := metrics.ResourceMetrics().AppendEmpty().Resource().Attributes()
	attributes.PutStr("existing", "value")
	attributes.PutStr(ServiceNameAttribute, "old-service")
	attributes.PutStr(DatabaseSystemAttribute, "old-system")

	require.NoError(t, wrapped.ConsumeMetrics(context.Background(), metrics))
	all := sink.AllMetrics()
	require.Len(t, all, 1)

	resource := all[0].ResourceMetrics().At(0).Resource().Attributes().AsRaw()
	require.Equal(t, "value", resource["existing"])
	require.Equal(t, "mysql-primary", resource[ServiceNameAttribute])
	require.Equal(t, "mysql", resource[DatabaseSystemAttribute])
	require.Equal(t, "mysql", resource[DatabaseSystemNameAttribute])
	require.Equal(t, "0.1.1", resource[CollectorVersionAttribute])
}

func TestResourceLogsConsumerSetsDatabaseAttributes(t *testing.T) {
	sink := &consumertest.LogsSink{}
	wrapped := NewResourceLogsConsumer(sink, "sqlserver", "sqlserver-primary", receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	})

	require.Equal(t, consumer.Capabilities{MutatesData: true}, wrapped.Capabilities())

	logs := plog.NewLogs()
	attributes := logs.ResourceLogs().AppendEmpty().Resource().Attributes()
	attributes.PutStr("existing", "value")
	attributes.PutStr(ServiceNameAttribute, "old-service")
	attributes.PutStr(DatabaseSystemAttribute, "old-system")

	require.NoError(t, wrapped.ConsumeLogs(context.Background(), logs))
	all := sink.AllLogs()
	require.Len(t, all, 1)

	resource := all[0].ResourceLogs().At(0).Resource().Attributes().AsRaw()
	require.Equal(t, "value", resource["existing"])
	require.Equal(t, "sqlserver-primary", resource[ServiceNameAttribute])
	require.Equal(t, "sqlserver", resource[DatabaseSystemAttribute])
	require.Equal(t, "sqlserver", resource[DatabaseSystemNameAttribute])
	require.Equal(t, "0.1.1", resource[CollectorVersionAttribute])
}

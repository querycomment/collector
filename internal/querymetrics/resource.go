// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"strings"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
)

const (
	ServiceNameAttribute        = "service.name"
	DatabaseSystemAttribute     = "db.system"
	DatabaseSystemNameAttribute = "db.system.name"
	CollectorVersionAttribute   = "querycomment.collector.version"
)

// SetDatabaseResourceAttributes sets the common database resource attributes
// used by QueryComment metrics and logs.
func SetDatabaseResourceAttributes(attributes pcommon.Map, databaseSystem string, serviceName string, settings receiver.Settings) {
	if serviceName = strings.TrimSpace(serviceName); serviceName != "" {
		attributes.PutStr(ServiceNameAttribute, serviceName)
	}
	if databaseSystem != "" {
		attributes.PutStr(DatabaseSystemAttribute, databaseSystem)
		attributes.PutStr(DatabaseSystemNameAttribute, databaseSystem)
	}
	attributes.PutStr(CollectorVersionAttribute, settings.BuildInfo.Version)
}

// NewResourceMetricsConsumer wraps a metrics consumer and stamps the common
// database resource attributes on every ResourceMetrics item it receives.
func NewResourceMetricsConsumer(
	next consumer.Metrics,
	databaseSystem string,
	serviceName string,
	settings receiver.Settings,
) consumer.Metrics {
	return resourceMetricsConsumer{
		next:           next,
		databaseSystem: databaseSystem,
		serviceName:    serviceName,
		settings:       settings,
	}
}

type resourceMetricsConsumer struct {
	next           consumer.Metrics
	databaseSystem string
	serviceName    string
	settings       receiver.Settings
}

func (c resourceMetricsConsumer) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: true}
}

func (c resourceMetricsConsumer) ConsumeMetrics(ctx context.Context, metrics pmetric.Metrics) error {
	for i := 0; i < metrics.ResourceMetrics().Len(); i++ {
		SetDatabaseResourceAttributes(
			metrics.ResourceMetrics().At(i).Resource().Attributes(),
			c.databaseSystem,
			c.serviceName,
			c.settings,
		)
	}
	return c.next.ConsumeMetrics(ctx, metrics)
}

// NewResourceLogsConsumer wraps a logs consumer and stamps the common database
// resource attributes on every ResourceLogs item it receives.
func NewResourceLogsConsumer(
	next consumer.Logs,
	databaseSystem string,
	serviceName string,
	settings receiver.Settings,
) consumer.Logs {
	return resourceLogsConsumer{
		next:           next,
		databaseSystem: databaseSystem,
		serviceName:    serviceName,
		settings:       settings,
	}
}

type resourceLogsConsumer struct {
	next           consumer.Logs
	databaseSystem string
	serviceName    string
	settings       receiver.Settings
}

func (c resourceLogsConsumer) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: true}
}

func (c resourceLogsConsumer) ConsumeLogs(ctx context.Context, logs plog.Logs) error {
	for i := 0; i < logs.ResourceLogs().Len(); i++ {
		SetDatabaseResourceAttributes(
			logs.ResourceLogs().At(i).Resource().Attributes(),
			c.databaseSystem,
			c.serviceName,
			c.settings,
		)
	}
	return c.next.ConsumeLogs(ctx, logs)
}

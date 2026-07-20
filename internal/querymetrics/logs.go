// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

const TopQueryEventName = "db.server.top_query"

type TopQueryEvent struct {
	Timestamp        time.Time
	StringAttributes map[string]string
	IntAttributes    map[string]int64
	DoubleAttributes map[string]float64
}

func BuildTopQueryLogs(scopeName, agentVersion, databaseSystem string, events []TopQueryEvent) plog.Logs {
	logs := plog.NewLogs()
	if len(events) == 0 {
		return logs
	}
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	resource := resourceLogs.Resource().Attributes()
	resource.PutStr("db.system", databaseSystem)
	resource.PutStr("db.system.name", databaseSystem)
	if agentVersion != "" {
		resource.PutStr("qc_agent_version", agentVersion)
	}
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	scopeLogs.Scope().SetName(scopeName)
	if agentVersion != "" {
		scopeLogs.Scope().SetVersion(agentVersion)
	}
	records := scopeLogs.LogRecords()
	records.EnsureCapacity(len(events))
	for _, event := range events {
		record := records.AppendEmpty()
		timestamp := pcommon.NewTimestampFromTime(event.Timestamp)
		record.SetTimestamp(timestamp)
		record.SetObservedTimestamp(timestamp)
		record.SetEventName(TopQueryEventName)
		attributes := record.Attributes()
		for key, value := range event.StringAttributes {
			attributes.PutStr(key, value)
		}
		for key, value := range event.IntAttributes {
			attributes.PutInt(key, value)
		}
		for key, value := range event.DoubleAttributes {
			attributes.PutDouble(key, value)
		}
	}
	return logs
}

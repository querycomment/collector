// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"fmt"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/querycomment/collector/internal/querymetrics"
)

const sqlServerExplainPlanEventName = "db.sqlserver.explain_plan"

func (s *sqlServerPlanScraper) buildPlanLogs(collectedAt time.Time, plans []sqlServerPlan) plog.Logs {
	logs := plog.NewLogs()
	if len(plans) == 0 {
		return logs
	}

	scopeLogs := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	s.scope.CopyTo(scopeLogs.Scope())
	records := scopeLogs.LogRecords()
	records.EnsureCapacity(len(plans))
	timestamp := pcommon.NewTimestampFromTime(collectedAt)

	for _, plan := range plans {
		row := plan.row
		record := records.AppendEmpty()
		record.SetTimestamp(timestamp)
		record.SetObservedTimestamp(timestamp)
		record.SetEventName(sqlServerExplainPlanEventName)
		record.Body().SetStr(fmt.Sprintf("Collected SQL Server explain plan for query_id: %s", row.queryID))
		attributes := record.Attributes()
		attributes.PutStr("db.namespace", row.databaseName)
		attributes.PutStr("db.query.id", row.queryID)
		attributes.PutStr("db.query.text", row.queryText)
		attributes.PutStr("db.sqlserver.query_hash", row.queryHash)
		attributes.PutStr("db.sqlserver.query_plan_hash", row.queryPlanHash)
		attributes.PutStr("db.sqlserver.query_plan", plan.text)
		attributes.PutStr("db.sqlserver.query_plan.hash", querymetrics.SQLSignature(plan.text))
	}
	return logs
}

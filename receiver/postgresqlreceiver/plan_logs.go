// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"fmt"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/querycomment/collector/internal/querymetrics"
)

const postgresExplainPlanEventName = "db.postgresql.explain_plan"

func (s *postgresPlanScraper) buildPlanLogs(collectedAt time.Time, plans []postgresPlan) plog.Logs {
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
		record.SetEventName(postgresExplainPlanEventName)
		record.Body().SetStr(fmt.Sprintf("Collected PostgreSQL explain plan for query_id: %s", row.queryID))
		attributes := record.Attributes()
		attributes.PutStr("db.namespace", row.databaseName)
		attributes.PutStr("db.query.id", row.queryID)
		attributes.PutStr("db.query.text", row.queryText)
		attributes.PutStr("db.postgresql.query_id", row.postgresQueryID)
		attributes.PutStr("db.postgresql.role.name", row.roleName)
		attributes.PutStr("db.postgresql.query_plan", plan.text)
		attributes.PutStr("db.postgresql.query_plan.hash", querymetrics.SQLSignature(plan.text))
	}
	return logs
}

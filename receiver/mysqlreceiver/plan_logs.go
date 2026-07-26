// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/querycomment/collector/internal/querymetrics"
)

const mysqlExplainPlanEventName = "db.mysql.explain_plan"

func (s *mySQLPlanScraper) buildPlanLogs(collectedAt time.Time, plans []mySQLPlan) plog.Logs {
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
		record.SetEventName(mysqlExplainPlanEventName)
		record.Body().SetStr(fmt.Sprintf("Collected MySQL explain plan for query_id: %s", row.queryID))
		attributes := record.Attributes()
		attributes.PutStr("db.namespace", row.schemaName)
		attributes.PutStr("db.query.id", row.queryID)
		attributes.PutStr("db.query.text", strings.TrimSpace(row.queryText))
		attributes.PutStr("db.mysql.query_plan", plan.text)
		attributes.PutStr("db.mysql.query_plan.hash", querymetrics.SQLSignature(plan.text))
	}
	return logs
}

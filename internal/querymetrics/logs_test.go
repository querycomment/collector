// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBuildTopQueryLogs(t *testing.T) {
	timestamp := time.Unix(100, 0)
	logs := BuildTopQueryLogs("querycomment", "1.2.3", "mysql", []TopQueryEvent{{
		Timestamp: timestamp,
		StringAttributes: map[string]string{
			"db.namespace":     "app",
			"db.query.text":    "SELECT ?",
			"mysql.query_plan": `{}`,
		},
		IntAttributes: map[string]int64{
			"mysql.count_star": 2,
		},
		DoubleAttributes: map[string]float64{
			"mysql.sum_timer_wait": 0.25,
		},
	}})

	require.Equal(t, 1, logs.LogRecordCount())
	resourceLogs := logs.ResourceLogs().At(0)
	value, ok := resourceLogs.Resource().Attributes().Get("db.system.name")
	require.True(t, ok)
	require.Equal(t, "mysql", value.Str())
	scopeLogs := resourceLogs.ScopeLogs().At(0)
	require.Equal(t, "querycomment", scopeLogs.Scope().Name())
	record := scopeLogs.LogRecords().At(0)
	require.Equal(t, TopQueryEventName, record.EventName())
	require.Equal(t, timestamp.UnixNano(), record.Timestamp().AsTime().UnixNano())
	value, ok = record.Attributes().Get("mysql.count_star")
	require.True(t, ok)
	require.Equal(t, int64(2), value.Int())
}

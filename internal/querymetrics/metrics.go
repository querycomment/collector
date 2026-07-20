// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

const AgentVersionAttribute = "qc_agent_version"

// AddAgentVersion adds the collector build version to every emitted resource.
func AddAgentVersion(metrics pmetric.Metrics, version string) pmetric.Metrics {
	resourceMetrics := metrics.ResourceMetrics()
	for i := 0; i < resourceMetrics.Len(); i++ {
		resourceMetrics.At(i).Resource().Attributes().PutStr(AgentVersionAttribute, version)
	}
	return metrics
}

// SetSumStartTimestamps applies restartable-cumulative start times using a key
// assembled from string data-point attributes in the requested order.
func SetSumStartTimestamps(
	metrics pmetric.Metrics,
	starts map[string]pcommon.Timestamp,
	attributeKeys ...string,
) {
	if len(starts) == 0 || len(attributeKeys) == 0 {
		return
	}
	resourceMetrics := metrics.ResourceMetrics()
	for i := 0; i < resourceMetrics.Len(); i++ {
		scopeMetrics := resourceMetrics.At(i).ScopeMetrics()
		for j := 0; j < scopeMetrics.Len(); j++ {
			allMetrics := scopeMetrics.At(j).Metrics()
			for k := 0; k < allMetrics.Len(); k++ {
				metric := allMetrics.At(k)
				if metric.Type() != pmetric.MetricTypeSum {
					continue
				}
				points := metric.Sum().DataPoints()
				for n := 0; n < points.Len(); n++ {
					point := points.At(n)
					var key strings.Builder
					valid := true
					for index, attributeKey := range attributeKeys {
						value, ok := point.Attributes().Get(attributeKey)
						if !ok || value.Type() != pcommon.ValueTypeStr {
							valid = false
							break
						}
						if index > 0 {
							key.WriteByte(0)
						}
						key.WriteString(value.Str())
					}
					if valid {
						if start, ok := starts[key.String()]; ok {
							point.SetStartTimestamp(start)
						}
					}
				}
			}
		}
	}
}

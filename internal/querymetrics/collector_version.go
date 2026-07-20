// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import "go.opentelemetry.io/collector/pdata/pmetric"

const CollectorVersionAttribute = "querycomment.collector.version"

// AddCollectorVersion adds the collector build version to every emitted resource.
func AddCollectorVersion(metrics pmetric.Metrics, version string) pmetric.Metrics {
	resourceMetrics := metrics.ResourceMetrics()
	for i := 0; i < resourceMetrics.Len(); i++ {
		resourceMetrics.At(i).Resource().Attributes().PutStr(CollectorVersionAttribute, version)
	}
	return metrics
}

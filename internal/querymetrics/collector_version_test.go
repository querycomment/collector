// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

func TestAddCollectorVersion(t *testing.T) {
	version := "0.1.1"
	metrics := pmetric.NewMetrics()
	for range 2 {
		metrics.ResourceMetrics().AppendEmpty().Resource().Attributes().PutStr("existing", "value")
	}

	got := AddCollectorVersion(metrics, version)
	require.Equal(t, 2, got.ResourceMetrics().Len())
	for i := 0; i < got.ResourceMetrics().Len(); i++ {
		attributes := got.ResourceMetrics().At(i).Resource().Attributes()
		require.Equal(t, "value", attributes.AsRaw()["existing"])
		require.Equal(t, version, attributes.AsRaw()[CollectorVersionAttribute])
	}
}

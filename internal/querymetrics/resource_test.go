// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/receiver"
)

func TestSetDatabaseResourceAttributes(t *testing.T) {
	attributes := pcommon.NewMap()
	attributes.PutStr("existing", "value")

	SetDatabaseResourceAttributes(attributes, "mysql", receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	})

	require.Equal(t, "value", attributes.AsRaw()["existing"])
	require.Equal(t, "mysql", attributes.AsRaw()[DatabaseSystemAttribute])
	require.Equal(t, "mysql", attributes.AsRaw()[DatabaseSystemNameAttribute])
	require.Equal(t, "0.1.1", attributes.AsRaw()[CollectorVersionAttribute])
}

func TestNewDatabaseResource(t *testing.T) {
	resource := NewDatabaseResource("postgresql", receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	})
	attributes := resource.Attributes()

	require.Equal(t, "postgresql", attributes.AsRaw()[DatabaseSystemAttribute])
	require.Equal(t, "postgresql", attributes.AsRaw()[DatabaseSystemNameAttribute])
	require.Equal(t, "0.1.1", attributes.AsRaw()[CollectorVersionAttribute])
}

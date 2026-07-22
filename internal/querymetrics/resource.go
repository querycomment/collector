// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/receiver"
)

const (
	DatabaseSystemAttribute     = "db.system"
	DatabaseSystemNameAttribute = "db.system.name"
	CollectorVersionAttribute   = "querycomment.collector.version"
)

// NewDatabaseResource creates a resource with the common database attributes
// used by QueryComment metrics and logs.
func NewDatabaseResource(databaseSystem string, settings receiver.Settings) pcommon.Resource {
	resource := pcommon.NewResource()
	SetDatabaseResourceAttributes(resource.Attributes(), databaseSystem, settings)
	return resource
}

// SetDatabaseResourceAttributes sets the common database resource attributes
// used by QueryComment metrics and logs.
func SetDatabaseResourceAttributes(attributes pcommon.Map, databaseSystem string, settings receiver.Settings) {
	if databaseSystem != "" {
		attributes.PutStr(DatabaseSystemAttribute, databaseSystem)
		attributes.PutStr(DatabaseSystemNameAttribute, databaseSystem)
	}
	attributes.PutStr(CollectorVersionAttribute, settings.BuildInfo.Version)
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
)

const (
	DatabaseSystemAttribute     = "db.system"
	DatabaseSystemNameAttribute = "db.system.name"
	CollectorVersionAttribute   = "querycomment.collector.version"
)

// NewDatabaseResource creates a resource with the common database attributes
// used by QueryComment metrics and logs.
func NewDatabaseResource(databaseSystem, collectorVersion string) pcommon.Resource {
	resource := pcommon.NewResource()
	SetDatabaseResourceAttributes(resource.Attributes(), databaseSystem, collectorVersion)
	return resource
}

// SetDatabaseResourceAttributes sets the common database resource attributes
// used by QueryComment metrics and logs.
func SetDatabaseResourceAttributes(attributes pcommon.Map, databaseSystem, collectorVersion string) {
	if databaseSystem != "" {
		attributes.PutStr(DatabaseSystemAttribute, databaseSystem)
		attributes.PutStr(DatabaseSystemNameAttribute, databaseSystem)
	}
	if collectorVersion != "" {
		attributes.PutStr(CollectorVersionAttribute, collectorVersion)
	}
}

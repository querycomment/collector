// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	_ "embed"
	"fmt"
	"strings"
	"text/template"
)

//go:embed templates/queryMetrics.tmpl
var postgresStatementsQueryTemplate string

var postgresStatementsQueryTmpl = template.Must(
	template.New("postgresStatementsQuery").Option("missingkey=error").Parse(postgresStatementsQueryTemplate),
)

type postgresStatementsQueryParams struct {
	TotalTime, MeanTime, MinTime, MaxTime, StddevTime string
	ReadTime, WriteTime                               string
	WALStats                                          bool
	WALFPI                                            bool
	PlanningStats                                     bool
}

func postgresStatementsQuery(capabilities postgresStatementCapabilities) string {
	params := postgresStatementsQueryParams(capabilities)
	var query strings.Builder
	if err := postgresStatementsQueryTmpl.Execute(&query, params); err != nil {
		panic(fmt.Errorf("execute PostgreSQL statement query template: %w", err))
	}
	return query.String()
}

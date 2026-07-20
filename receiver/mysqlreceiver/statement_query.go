// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"bytes"
	_ "embed"
	"fmt"
	"text/template"

	"github.com/querycomment/collector/internal/querymetrics"
)

//go:embed templates/queryMetrics.tmpl
var mysqlStatementsQueryTemplate string

var mysqlStatementsQueryTmpl = template.Must(
	template.New("mysqlStatementsQuery").Option("missingkey=error").Parse(mysqlStatementsQueryTemplate),
)

func mysqlStatementsQuery(capabilities mysqlStatementCapabilities, limit int) string {
	var query bytes.Buffer
	if err := mysqlStatementsQueryTmpl.Execute(&query, struct {
		AdvancedDigestColumns bool
		QuerySampleTextColumn bool
		Limit                 int
		MaxQueryTextBytes     int
	}{
		AdvancedDigestColumns: capabilities.advancedDigestColumns,
		QuerySampleTextColumn: capabilities.querySampleTextColumn,
		Limit:                 limit,
		MaxQueryTextBytes:     querymetrics.MaxQueryTextBytes,
	}); err != nil {
		panic(fmt.Errorf("execute MySQL statement query template: %w", err))
	}
	return query.String()
}

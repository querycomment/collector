// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package planxml

import (
	"encoding/xml"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizeObfuscatesSensitiveAttributes(t *testing.T) {
	plan, err := os.ReadFile("testdata/showplan.xml")
	require.NoError(t, err)

	sanitized, err := Sanitize(plan, 1<<20)
	require.NoError(t, err)
	require.NotContains(t, string(sanitized), "secret@example.com")
	require.Contains(t, string(sanitized), "SalesDB")
	require.Contains(t, string(sanitized), "sales")
	require.Contains(t, string(sanitized), "Orders")
	require.Contains(t, string(sanitized), "IX_Orders_Email")
	require.Contains(t, string(sanitized), "customer_email")
	require.Contains(t, string(sanitized), `CustomAttribute="keep-me"`)
	require.NotContains(
		t,
		string(sanitized),
		`xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan"`,
	)

	var document struct {
		XMLName xml.Name
	}
	require.NoError(t, xml.Unmarshal(sanitized, &document))
	require.Equal(t, "ShowPlanXML", document.XMLName.Local)
}

func TestSanitizePreservesElementText(t *testing.T) {
	sanitized, err := Sanitize([]byte(`<ShowPlanXML><Info>  useful text  </Info></ShowPlanXML>`), 1<<20)
	require.NoError(t, err)
	require.Contains(t, string(sanitized), `<Info>  useful text  </Info>`)
}

func TestSanitizeReturnsXMLParserErrors(t *testing.T) {
	_, err := Sanitize([]byte(`<ShowPlanXML><RelOp></ShowPlanXML>`), 1<<20)
	require.Error(t, err)
}

func TestSanitizePreservesNonElementTokens(t *testing.T) {
	sanitized, err := Sanitize([]byte(`<?xml version="1.0"?><ShowPlanXML />`), 1<<20)
	require.NoError(t, err)
	require.Equal(t, `<?xml version="1.0"?><ShowPlanXML></ShowPlanXML>`, string(sanitized))
}

func TestSanitizeEnforcesInputAndOutputLimits(t *testing.T) {
	plan := []byte(`<ShowPlanXML><Info>value</Info></ShowPlanXML>`)

	_, err := Sanitize(plan, len(plan)-1)
	require.ErrorContains(t, err, "input size limit")

	plan = []byte(`<ShowPlanXML/>`)
	_, err = Sanitize(plan, len(plan))
	require.ErrorContains(t, err, "output size limit")

	_, err = Sanitize(plan, 0)
	require.ErrorContains(t, err, "must be greater than zero")
}

func TestSanitizeRejectsEmptyPlan(t *testing.T) {
	_, err := Sanitize(nil, 1<<20)
	require.ErrorContains(t, err, "empty SQL Server plan")
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package planxml

import (
	"encoding/xml"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizeObfuscatesSensitiveAttributes(t *testing.T) {
	plan, err := os.ReadFile("testdata/showplan.xml")
	require.NoError(t, err)

	sanitized, err := NewSanitizer().Sanitize(plan, 1<<20)
	require.NoError(t, err)
	require.NotContains(t, string(sanitized), "secret@example.com")
	require.Contains(t, string(sanitized), "SalesDB")
	require.Contains(t, string(sanitized), "sales")
	require.Contains(t, string(sanitized), "Orders")
	require.Contains(t, string(sanitized), "IX_Orders_Email")
	require.Contains(t, string(sanitized), "customer_email")
	require.Contains(t, string(sanitized), `CustomAttribute="keep-me"`)

	var document struct {
		XMLName xml.Name
	}
	require.NoError(t, xml.Unmarshal(sanitized, &document))
	require.Equal(t, "ShowPlanXML", document.XMLName.Local)
}

func TestSanitizeTrimsElementText(t *testing.T) {
	sanitized, err := NewSanitizer().Sanitize([]byte(`<ShowPlanXML><Info>  useful text  </Info></ShowPlanXML>`), 1<<20)
	require.NoError(t, err)
	require.Contains(t, string(sanitized), `<Info>useful text</Info>`)
	require.NotContains(t, string(sanitized), "  useful text  ")
}

func TestSanitizeRejectsUnsafeOrMalformedXML(t *testing.T) {
	tests := map[string]string{
		"DTD":                    `<!DOCTYPE plan [<!ENTITY secret "value">]><ShowPlanXML>&secret;</ShowPlanXML>`,
		"directive":              `<!SOMETHING value><ShowPlanXML />`,
		"processing instruction": `<ShowPlanXML><?querycomment value?></ShowPlanXML>`,
		"malformed":              `<ShowPlanXML><RelOp></ShowPlanXML>`,
		"missing root":           `only text`,
		"multiple roots":         `<ShowPlanXML /><ShowPlanXML />`,
	}

	for name, plan := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := NewSanitizer().Sanitize([]byte(plan), 1<<20)
			require.Error(t, err)
		})
	}
}

func TestSanitizeAcceptsXMLDeclaration(t *testing.T) {
	sanitized, err := NewSanitizer().Sanitize([]byte(`<?xml version="1.0"?><ShowPlanXML />`), 1<<20)
	require.NoError(t, err)
	require.Equal(t, `<ShowPlanXML></ShowPlanXML>`, string(sanitized))
}

func TestSanitizeEnforcesInputAndOutputLimits(t *testing.T) {
	sanitizer := NewSanitizer()
	plan := []byte(`<ShowPlanXML><Info>value</Info></ShowPlanXML>`)

	_, err := sanitizer.Sanitize(plan, len(plan)-1)
	require.ErrorContains(t, err, "input size limit")

	_, err = sanitizer.sanitize(plan, len(plan), 8)
	require.ErrorContains(t, err, "output size limit")

	_, err = sanitizer.Sanitize(plan, 0)
	require.ErrorContains(t, err, "must be greater than zero")
}

func TestSanitizeRejectsEmptyPlan(t *testing.T) {
	_, err := NewSanitizer().Sanitize(nil, 1<<20)
	require.ErrorContains(t, err, "empty SQL Server plan")
}

func TestSanitizeSupportsConcurrentCalls(t *testing.T) {
	plan, err := os.ReadFile("testdata/showplan.xml")
	require.NoError(t, err)
	sanitizer := NewSanitizer()
	errs := make(chan error, 8)

	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, err := sanitizer.Sanitize(plan, 1<<20)
			errs <- err
		}()
	}
	workers.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

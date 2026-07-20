// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
)

const (
	maxSQLServerPlanDepth  = 128
	maxSQLServerPlanTokens = 1_000_000
)

var sqlServerSensitivePlanAttributes = map[string]struct{}{
	"statementtext":          {},
	"constvalue":             {},
	"scalarstring":           {},
	"parametercompiledvalue": {},
	"parameterruntimevalue":  {},
}

// ShowPlan is extensible and SQL Server adds attributes over time. Preserve
// only attributes whose semantics are known to be structural, numeric, or
// identifier metadata. Sensitive attributes are obfuscated above; every
// unknown attribute is redacted below so a future query-derived field cannot
// silently bypass the sanitizer.
var sqlServerSafePlanAttributes = map[string]struct{}{
	"ansi_nulls":                            {},
	"ansi_padding":                          {},
	"ansi_warnings":                         {},
	"arithabort":                            {},
	"avgrowsize":                            {},
	"build":                                 {},
	"cachedplansize":                        {},
	"cardinalityestimationmodelversion":     {},
	"column":                                {},
	"compareop":                             {},
	"compilecpu":                            {},
	"compilememory":                         {},
	"compiletime":                           {},
	"concat_null_yields_null":               {},
	"database":                              {},
	"estimatecpu":                           {},
	"estimateio":                            {},
	"estimaterebinds":                       {},
	"estimaterewinds":                       {},
	"estimaterows":                          {},
	"estimatedavailabledegreeofparallelism": {},
	"estimatedavailablememorygrant":         {},
	"estimatedexecutionmode":                {},
	"estimatedpagescached":                  {},
	"estimatedrowsread":                     {},
	"estimatedtotalsubtreecost":             {},
	"forcescan":                             {},
	"forceseek":                             {},
	"forcedindex":                           {},
	"index":                                 {},
	"indexkind":                             {},
	"iscompiletime":                         {},
	"lastupdate":                            {},
	"logicalop":                             {},
	"maxcompilememory":                      {},
	"modificationcount":                     {},
	"nodeid":                                {},
	"noexpandhint":                          {},
	"numeric_roundabort":                    {},
	"operation":                             {},
	"ordered":                               {},
	"parallel":                              {},
	"parameterdatatype":                     {},
	"partitioned":                           {},
	"physicalop":                            {},
	"quoted_identifier":                     {},
	"queryhash":                             {},
	"queryplanhash":                         {},
	"retrievedfromcache":                    {},
	"samplingpercent":                       {},
	"schema":                                {},
	"scope":                                 {},
	"securitypolicyapplied":                 {},
	"serialdesiredmemory":                   {},
	"serialrequiredmemory":                  {},
	"server":                                {},
	"statementcompid":                       {},
	"statementestrows":                      {},
	"statementid":                           {},
	"statementoptmlevel":                    {},
	"statementsubtreecost":                  {},
	"statementtype":                         {},
	"statistics":                            {},
	"storage":                               {},
	"table":                                 {},
	"tablecardinality":                      {},
	"version":                               {},
	"xmlns":                                 {},
}

type sqlServerPlanAttributeObfuscator func(string) (string, error)

func newSQLServerPlanAttributeObfuscator() sqlServerPlanAttributeObfuscator {
	planObfuscator := obfuscate.NewObfuscator(obfuscate.Config{
		SQL: obfuscate.SQLConfig{DBMS: "mssql"},
	})
	return func(value string) (string, error) {
		obfuscated, err := planObfuscator.ObfuscateSQLString(value)
		if err != nil {
			return "", err
		}
		result := strings.TrimSpace(obfuscated.Query)
		if strings.TrimSpace(value) != "" && result == "" {
			return "", errors.New("plan attribute obfuscation returned an empty value")
		}
		return result, nil
	}
}

// sanitizeSQLServerPlan parses and rewrites ShowPlan XML without resolving
// directives or entities. It fails closed: callers must never fall back to the
// raw plan when this function returns an error.
func sanitizeSQLServerPlan(
	ctx context.Context,
	rawPlan string,
	maxBytes int,
	obfuscateAttribute sqlServerPlanAttributeObfuscator,
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if rawPlan == "" {
		return "", errors.New("empty SQL Server plan")
	}
	if maxBytes <= 0 || len(rawPlan) > maxBytes {
		return "", errors.New("SQL Server plan exceeds configured size limit")
	}
	if obfuscateAttribute == nil {
		return "", errors.New("SQL Server plan obfuscator is unavailable")
	}
	// XML markup names are case-sensitive; avoiding a full uppercase copy also
	// keeps peak sanitizer memory proportional to the configured input bound.
	if strings.Contains(rawPlan, "<!DOCTYPE") || strings.Contains(rawPlan, "<!ENTITY") {
		return "", errors.New("SQL Server plan contains a forbidden XML declaration")
	}

	decoder := xml.NewDecoder(strings.NewReader(rawPlan))
	decoder.Strict = true
	output := &boundedPlanWriter{maximum: maxBytes}
	encoder := xml.NewEncoder(output)
	depth := 0
	tokens := 0
	rootSeen := false
	rootClosed := false

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", fmt.Errorf("parse SQL Server plan XML: %w", err)
		}
		tokens++
		if tokens > maxSQLServerPlanTokens {
			return "", errors.New("SQL Server plan exceeds XML token limit")
		}

		switch value := token.(type) {
		case xml.StartElement:
			if depth == 0 {
				if rootSeen || value.Name.Local != "ShowPlanXML" {
					return "", errors.New("SQL Server plan has an invalid XML root")
				}
				rootSeen = true
			}
			if rootClosed {
				return "", errors.New("SQL Server plan contains multiple XML roots")
			}
			depth++
			if depth > maxSQLServerPlanDepth {
				return "", errors.New("SQL Server plan exceeds XML depth limit")
			}
			for i := range value.Attr {
				attributeName := strings.ToLower(value.Attr[i].Name.Local)
				if value.Attr[i].Value == "" {
					continue
				}
				if _, sensitive := sqlServerSensitivePlanAttributes[attributeName]; !sensitive {
					if _, safe := sqlServerSafePlanAttributes[attributeName]; !safe {
						value.Attr[i].Value = "?"
					}
					continue
				}
				obfuscated, err := obfuscateAttribute(value.Attr[i].Value)
				if err != nil {
					return "", fmt.Errorf("obfuscate SQL Server plan attribute: %w", err)
				}
				if err := ctx.Err(); err != nil {
					return "", err
				}
				value.Attr[i].Value = obfuscated
			}
			if err := encoder.EncodeToken(value); err != nil {
				return "", fmt.Errorf("encode SQL Server plan XML: %w", err)
			}
		case xml.EndElement:
			if depth <= 0 {
				return "", errors.New("SQL Server plan contains an unmatched XML end element")
			}
			if err := encoder.EncodeToken(value); err != nil {
				return "", fmt.Errorf("encode SQL Server plan XML: %w", err)
			}
			depth--
			if depth == 0 {
				rootClosed = true
			}
		case xml.CharData:
			trimmed := bytes.TrimSpace(value)
			if len(trimmed) == 0 {
				continue
			}
			// ShowPlan is attribute-oriented. Redact unexpected text nodes rather
			// than allowing an extension to become an unstructured escape hatch.
			if err := encoder.EncodeToken(xml.CharData("?")); err != nil {
				return "", fmt.Errorf("encode SQL Server plan XML: %w", err)
			}
		case xml.Comment:
			// Comments are not plan structure and may contain arbitrary SQL.
			continue
		case xml.Directive:
			return "", errors.New("SQL Server plan contains a forbidden XML directive")
		case xml.ProcInst:
			// The XML declaration carries no plan data and is safe to omit. All
			// other processing instructions are rejected.
			if !strings.EqualFold(value.Target, "xml") || rootSeen {
				return "", errors.New("SQL Server plan contains a forbidden processing instruction")
			}
		default:
			return "", errors.New("SQL Server plan contains an unsupported XML token")
		}
	}
	if !rootSeen || !rootClosed || depth != 0 {
		return "", errors.New("SQL Server plan XML is incomplete")
	}
	if err := encoder.Flush(); err != nil {
		return "", fmt.Errorf("finish SQL Server plan XML: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return output.String(), nil
}

type boundedPlanWriter struct {
	buffer  bytes.Buffer
	maximum int
}

func (w *boundedPlanWriter) Write(data []byte) (int, error) {
	if w.buffer.Len()+len(data) > w.maximum {
		return 0, errors.New("sanitized SQL Server plan exceeds configured size limit")
	}
	return w.buffer.Write(data)
}

func (w *boundedPlanWriter) String() string {
	return w.buffer.String()
}

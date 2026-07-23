// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package planxml

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
)

const sqlServerDBMS = "mssql"

type Sanitizer struct {
	obfuscator *obfuscate.Obfuscator
}

func NewSanitizer() *Sanitizer {
	return &Sanitizer{
		obfuscator: obfuscate.NewObfuscator(obfuscate.Config{
			SQL: obfuscate.SQLConfig{
				DBMS:            sqlServerDBMS,
				KeepSQLAlias:    true,
				ObfuscationMode: obfuscate.ObfuscateAndNormalize,
			},
		}),
	}
}

func (s *Sanitizer) Sanitize(plan []byte, maxBytes int) ([]byte, error) {
	return s.sanitize(plan, maxBytes, maxBytes)
}

func (s *Sanitizer) sanitize(plan []byte, maxInputBytes, maxOutputBytes int) ([]byte, error) {
	if len(plan) == 0 {
		return nil, errors.New("empty SQL Server plan")
	}
	if maxInputBytes <= 0 || maxOutputBytes <= 0 {
		return nil, errors.New("SQL Server plan size limit must be greater than zero")
	}
	if len(plan) > maxInputBytes {
		return nil, errors.New("SQL Server plan exceeds configured input size limit")
	}

	decoder := xml.NewDecoder(bytes.NewReader(plan))
	var output bytes.Buffer
	encoder := xml.NewEncoder(&output)
	depth := 0
	rootSeen := false

	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse SQL Server plan: %w", err)
		}

		encodedToken := token
		switch token := token.(type) {
		case xml.Directive:
			return nil, errors.New("SQL Server plan contains an XML directive")
		case xml.ProcInst:
			if !strings.EqualFold(token.Target, "xml") || rootSeen {
				return nil, errors.New("SQL Server plan contains an XML processing instruction")
			}
			continue
		case xml.StartElement:
			if depth == 0 {
				if rootSeen {
					return nil, errors.New("SQL Server plan contains multiple root elements")
				}
				rootSeen = true
			}
			if err := s.sanitizeAttributes(&token); err != nil {
				return nil, err
			}
			depth++
			encodedToken = token
		case xml.EndElement:
			depth--
		case xml.CharData:
			trimmed := strings.TrimSpace(string(token))
			if trimmed == "" {
				continue
			}
			if depth == 0 {
				return nil, errors.New("SQL Server plan contains text outside the root element")
			}
			token = xml.CharData(trimmed)
			encodedToken = token
		}

		if err := encoder.EncodeToken(encodedToken); err != nil {
			return nil, fmt.Errorf("encode sanitized SQL Server plan: %w", err)
		}
	}

	if !rootSeen {
		return nil, errors.New("SQL Server plan has no root element")
	}
	if err := encoder.Flush(); err != nil {
		return nil, fmt.Errorf("encode sanitized SQL Server plan: %w", err)
	}
	if output.Len() > maxOutputBytes {
		return nil, errors.New("sanitized SQL Server plan exceeds configured output size limit")
	}
	return output.Bytes(), nil
}

func (s *Sanitizer) sanitizeAttributes(element *xml.StartElement) error {
	attributes := element.Attr[:0]
	for i := range element.Attr {
		attribute := element.Attr[i]
		if attribute.Name.Local == "xmlns" || attribute.Name.Space == "xmlns" {
			continue
		}
		if !isSensitiveAttribute(attribute.Name.Local) || attribute.Value == "" {
			attributes = append(attributes, attribute)
			continue
		}

		obfuscated, err := s.obfuscator.ObfuscateSQLString(attribute.Value)
		if err != nil {
			return fmt.Errorf("obfuscate SQL Server plan attribute %q: %w", attribute.Name.Local, err)
		}
		attribute.Value = obfuscated.Query
		attributes = append(attributes, attribute)
	}
	element.Attr = attributes
	return nil
}

func isSensitiveAttribute(name string) bool {
	switch name {
	case "StatementText", "ConstValue", "ScalarString", "ParameterCompiledValue":
		return true
	default:
		return false
	}
}

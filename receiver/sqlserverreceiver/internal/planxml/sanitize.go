// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package planxml

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
)

const sqlServerDBMS = "mssql"

var obfuscatorConfig = obfuscate.Config{
	SQL: obfuscate.SQLConfig{
		DBMS:            sqlServerDBMS,
		KeepSQLAlias:    true,
		ObfuscationMode: obfuscate.ObfuscateAndNormalize,
	},
}

func Sanitize(plan []byte, maxBytes int) (sanitized []byte, err error) {
	if len(plan) == 0 {
		return nil, errors.New("empty SQL Server plan")
	}
	if maxBytes <= 0 {
		return nil, errors.New("SQL Server plan size limit must be greater than zero")
	}
	if len(plan) > maxBytes {
		return nil, errors.New("SQL Server plan exceeds configured input size limit")
	}

	obfuscator := obfuscate.NewObfuscator(obfuscatorConfig)
	defer obfuscator.Stop()

	decoder := xml.NewDecoder(bytes.NewReader(plan))
	var output bytes.Buffer
	encoder := xml.NewEncoder(&output)
	defer func() {
		if closeErr := encoder.Close(); err == nil && closeErr != nil {
			sanitized = nil
			err = fmt.Errorf("close sanitized SQL Server plan encoder: %w", closeErr)
		}
	}()

	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse SQL Server plan: %w", err)
		}

		if start, ok := token.(xml.StartElement); ok {
			if err := sanitizeAttributes(&start, obfuscator); err != nil {
				return nil, err
			}
			token = start
		}

		if err := encoder.EncodeToken(token); err != nil {
			return nil, fmt.Errorf("encode sanitized SQL Server plan: %w", err)
		}
	}

	if err := encoder.Flush(); err != nil {
		return nil, fmt.Errorf("encode sanitized SQL Server plan: %w", err)
	}
	if output.Len() > maxBytes {
		return nil, errors.New("sanitized SQL Server plan exceeds configured output size limit")
	}
	return output.Bytes(), nil
}

func sanitizeAttributes(element *xml.StartElement, obfuscator *obfuscate.Obfuscator) error {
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

		obfuscated, err := obfuscator.ObfuscateSQLString(attribute.Value)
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

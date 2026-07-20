// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const maxJSONShapeDepth = 256

type jsonContainerState struct {
	delim                  json.Delim
	expectingObjectKey     bool
	retainedValueIsPending bool
}

// ValidateJSONScalarLeaves verifies that raw contains exactly one JSON value
// with the requested root and that every retained field has a scalar value.
// This protects subtree-wide JSON allowlists from silently exposing data if a
// field that was scalar when reviewed becomes an object or array later.
//
// Callers must enforce their byte limit before calling this function. The
// decoder streams tokens and the nesting limit bounds its container stack.
func ValidateJSONScalarLeaves(raw string, expectedRoot byte, retainedFields map[string]struct{}) error {
	if expectedRoot != '{' && expectedRoot != '[' {
		return errors.New("unsupported expected JSON root")
	}

	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()

	first, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("read JSON root: %w", err)
	}
	root, ok := first.(json.Delim)
	if !ok || byte(root) != expectedRoot {
		return fmt.Errorf("unexpected JSON root: expected %q", expectedRoot)
	}

	stack := []jsonContainerState{{
		delim:              root,
		expectingObjectKey: root == '{',
	}}
	for len(stack) > 0 {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("validate JSON shape: %w", err)
		}

		current := &stack[len(stack)-1]
		if current.delim == '{' && current.expectingObjectKey {
			if delim, ok := token.(json.Delim); ok && delim == '}' {
				stack = stack[:len(stack)-1]
				continue
			}

			key, ok := token.(string)
			if !ok {
				return errors.New("invalid JSON object key")
			}
			_, current.retainedValueIsPending = retainedFields[key]
			current.expectingObjectKey = false
			continue
		}

		if current.delim == '[' {
			if delim, ok := token.(json.Delim); ok && delim == ']' {
				stack = stack[:len(stack)-1]
				continue
			}
		}

		if delim, ok := token.(json.Delim); ok && (delim == '{' || delim == '[') {
			if current.delim == '{' && current.retainedValueIsPending {
				return errors.New("retained JSON field has a composite value")
			}
			if current.delim == '{' {
				current.expectingObjectKey = true
				current.retainedValueIsPending = false
			}
			if len(stack) >= maxJSONShapeDepth {
				return errors.New("JSON nesting exceeds shape-validation limit")
			}
			stack = append(stack, jsonContainerState{
				delim:              delim,
				expectingObjectKey: delim == '{',
			})
			continue
		}

		if current.delim == '{' {
			current.expectingObjectKey = true
			current.retainedValueIsPending = false
		}
	}

	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple JSON root values")
		}
		return fmt.Errorf("validate trailing JSON data: %w", err)
	}
	return nil
}

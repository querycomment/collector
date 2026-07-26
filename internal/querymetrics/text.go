// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import "unicode/utf8"

func LimitQueryText(queryText string) string {
	if len(queryText) <= MaxQueryTextBytes {
		return queryText
	}
	end := MaxQueryTextBytes
	for end > 0 && !utf8.RuneStart(queryText[end]) {
		end--
	}
	return queryText[:end]
}

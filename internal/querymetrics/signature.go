// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"crypto/sha256"
	"encoding/hex"
)

// SQLSignature returns a stable 128-bit identifier for normalized SQL text.
func SQLSignature(normalizedQuery string) string {
	sum := sha256.Sum256([]byte(normalizedQuery))
	return hex.EncodeToString(sum[:16])
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"encoding/hex"
	"strings"

	"github.com/DataDog/go-sqllexer"

	"github.com/querycomment/collector/internal/querymetrics"
)

func (s *sqlServerScraper) prepareStatementRows(rows []sqlServerStatementRow) {
	for i := range rows {
		row := &rows[i]
		row.queryHash = hex.EncodeToString(row.rawQueryHash)
		row.queryPlanHash = hex.EncodeToString(row.rawQueryPlanHash)

		normalized, ok := "", false
		if row.queryTextOversized {
			// SQL Server returned only the boolean marker, never the oversized
			// statement. Keep the native identity and negative-cache plan work.
			s.planFailureCache.Add(row.failurePlanCacheKey(), struct{}{})
		} else {
			normalized, ok = s.normalize(row.queryText)
			if ok && len(normalized) > querymetrics.MaxQueryTextBytes {
				ok = false
				row.queryTextOversized = true
				s.planFailureCache.Add(row.failurePlanCacheKey(), struct{}{})
			}
		}
		if !ok {
			row.queryText = ""
			// Preserve safe metric coverage without retaining or exporting raw SQL.
			// The normalized flag remains false, which makes plan collection
			// ineligible for this row.
			row.queryID = querymetrics.SQLSignature("sqlserver-native\x00" + row.key())
			continue
		}
		row.queryText = normalized
		row.normalized = true
		row.queryID = querymetrics.SQLSignature(normalized)
	}
}

func (s *sqlServerScraper) normalize(statement string) (string, bool) {
	normalized, _, err := sqllexer.ObfuscateAndNormalize(
		statement,
		s.obfuscator,
		s.normalizer,
		sqllexer.WithDBMS(sqllexer.DBMSSQLServer),
	)
	if err != nil || strings.TrimSpace(normalized) == "" {
		return "", false
	}
	return strings.TrimSpace(normalized), true
}

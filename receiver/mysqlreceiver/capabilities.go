// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"strconv"
	"strings"
)

var mysqlVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)`)

type mysqlStatementCapabilities struct {
	advancedDigestColumns bool
	querySampleTextColumn bool
}

func mysqlStatementCapabilitiesForVersion(version string) mysqlStatementCapabilities {
	return mysqlStatementCapabilities{
		advancedDigestColumns: mysqlVersionSupportsAdvancedDigest(version),
		querySampleTextColumn: mysqlVersionSupportsQuerySampleText(version),
	}
}

func discoverMySQLDigestCapabilities(ctx context.Context, db *sql.DB) (mysqlStatementCapabilities, error) {
	rows, err := db.QueryContext(ctx, `/* qc-agent */
SELECT COLUMN_NAME
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = 'performance_schema'
	  AND TABLE_NAME = 'events_statements_summary_by_digest'
	  AND COLUMN_NAME IN ('QUANTILE_95', 'QUANTILE_99', 'MAX_TOTAL_MEMORY', 'QUERY_SAMPLE_TEXT')`)
	if err != nil {
		return mysqlStatementCapabilities{}, err
	}
	defer rows.Close()
	columns := make(map[string]struct{}, 4)
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return mysqlStatementCapabilities{}, err
		}
		columns[strings.ToUpper(column)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return mysqlStatementCapabilities{}, err
	}
	_, p95 := columns["QUANTILE_95"]
	_, p99 := columns["QUANTILE_99"]
	_, memory := columns["MAX_TOTAL_MEMORY"]
	_, querySampleTextColumn := columns["QUERY_SAMPLE_TEXT"]
	return mysqlStatementCapabilities{
		advancedDigestColumns: p95 && p99 && memory,
		querySampleTextColumn: querySampleTextColumn,
	}, nil
}

func mysqlVersionSupportsAdvancedDigest(version string) bool {
	return mysqlVersionAtLeast(version, 8, 0, 31)
}

func mysqlVersionSupportsQuerySampleText(version string) bool {
	return mysqlVersionAtLeast(version, 8, 0, 3)
}

func mysqlVersionSupportsExplainInto(version string) bool {
	return mysqlVersionAtLeast(version, 8, 1, 0)
}

func mysqlVersionAtLeast(version string, minimumMajor, minimumMinor, minimumPatch int) bool {
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return false
	}
	matches := mysqlVersionPattern.FindStringSubmatch(version)
	if len(matches) != 4 {
		return false
	}
	major, errMajor := strconv.Atoi(matches[1])
	minor, errMinor := strconv.Atoi(matches[2])
	patch, errPatch := strconv.Atoi(matches[3])
	if errMajor != nil || errMinor != nil || errPatch != nil {
		return false
	}
	return major > minimumMajor ||
		(major == minimumMajor && (minor > minimumMinor || (minor == minimumMinor && patch >= minimumPatch)))
}

// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"regexp"
	"strconv"
	"strings"
)

var mysqlVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)`)

type mysqlStatementCapabilities struct {
	digestExtendedColumns bool
	querySampleTextColumn bool
}

func mysqlStatementCapabilitiesForVersion(version string) mysqlStatementCapabilities {
	return mysqlStatementCapabilities{
		digestExtendedColumns: mysqlVersionSupportsDigestExtendedColumns(version),
		querySampleTextColumn: mysqlVersionSupportsQuerySampleText(version),
	}
}

func mysqlVersionSupportsDigestExtendedColumns(version string) bool {
	return mysqlVersionAtLeast(version, 8, 0, 31)
}

func mysqlVersionSupportsQuerySampleText(version string) bool {
	return mysqlVersionAtLeast(version, 8, 0, 3)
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

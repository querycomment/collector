// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

const (
	postgresVersion13 = 130000
	postgresVersion17 = 170000
)

func (s *postgresScraper) applyServerVersion(serverVersion int) {
	s.serverVersion = serverVersion
	s.applyStatementCapabilities(postgresStatementCapabilitiesForServerVersion(serverVersion))
}

func (s *postgresScraper) applyStatementCapabilities(capabilities postgresStatementCapabilities) {
	s.statementsQuery = postgresStatementsQuery(capabilities)
	s.statementCapabilities = capabilities
}

type postgresStatementCapabilities struct {
	TotalTime, MeanTime, MinTime, MaxTime, StddevTime string
	ReadTime, WriteTime                               string
	WALStats                                          bool
	WALFPI                                            bool
	PlanningStats                                     bool
}

func postgresStatementCapabilitiesForServerVersion(serverVersion int) postgresStatementCapabilities {
	capabilities := postgresStatementCapabilities{
		TotalTime:     "pgss.total_exec_time",
		MeanTime:      "pgss.mean_exec_time",
		MinTime:       "pgss.min_exec_time",
		MaxTime:       "pgss.max_exec_time",
		StddevTime:    "pgss.stddev_exec_time",
		ReadTime:      "pgss.blk_read_time",
		WriteTime:     "pgss.blk_write_time",
		WALStats:      serverVersion >= postgresVersion13,
		WALFPI:        serverVersion >= postgresVersion13,
		PlanningStats: serverVersion >= postgresVersion13,
	}
	switch {
	case serverVersion < postgresVersion13:
		capabilities.TotalTime = "pgss.total_time"
		capabilities.MeanTime = "pgss.mean_time"
		capabilities.MinTime = "pgss.min_time"
		capabilities.MaxTime = "pgss.max_time"
		capabilities.StddevTime = "pgss.stddev_time"
	case serverVersion >= postgresVersion17:
		capabilities.ReadTime = "pgss.shared_blk_read_time"
		capabilities.WriteTime = "pgss.shared_blk_write_time"
	}
	return capabilities
}

func discoverPostgresStatementCapabilities(ctx context.Context, db *sql.DB) (postgresStatementCapabilities, error) {
	rows, err := db.QueryContext(ctx, `/* qc-agent */
SELECT attribute.attname
FROM pg_catalog.pg_attribute AS attribute
WHERE attribute.attrelid = pg_catalog.to_regclass('pg_stat_statements')
  AND attribute.attnum > 0
  AND NOT attribute.attisdropped`)
	if err != nil {
		return postgresStatementCapabilities{}, err
	}
	defer rows.Close()
	columns := make(map[string]struct{})
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return postgresStatementCapabilities{}, err
		}
		columns[column] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return postgresStatementCapabilities{}, err
	}
	if len(columns) == 0 {
		return postgresStatementCapabilities{}, errors.New("pg_stat_statements is not installed or is not visible in search_path")
	}

	choose := func(modern, legacy string) (string, error) {
		if _, ok := columns[modern]; ok {
			return "pgss." + modern, nil
		}
		if _, ok := columns[legacy]; ok {
			return "pgss." + legacy, nil
		}
		return "", fmt.Errorf("pg_stat_statements exposes neither %s nor %s", modern, legacy)
	}
	capabilities := postgresStatementCapabilities{}
	for destinations, names := range map[*string][2]string{
		&capabilities.TotalTime:  {"total_exec_time", "total_time"},
		&capabilities.MeanTime:   {"mean_exec_time", "mean_time"},
		&capabilities.MinTime:    {"min_exec_time", "min_time"},
		&capabilities.MaxTime:    {"max_exec_time", "max_time"},
		&capabilities.StddevTime: {"stddev_exec_time", "stddev_time"},
		&capabilities.ReadTime:   {"shared_blk_read_time", "blk_read_time"},
		&capabilities.WriteTime:  {"shared_blk_write_time", "blk_write_time"},
	} {
		selected, err := choose(names[0], names[1])
		if err != nil {
			return postgresStatementCapabilities{}, err
		}
		*destinations = selected
	}
	_, walRecords := columns["wal_records"]
	_, walBytes := columns["wal_bytes"]
	capabilities.WALStats = walRecords && walBytes
	_, capabilities.WALFPI = columns["wal_fpi"]
	planningColumns := []string{
		"total_plan_time", "mean_plan_time", "min_plan_time", "max_plan_time", "stddev_plan_time",
	}
	capabilities.PlanningStats = true
	for _, column := range planningColumns {
		if _, ok := columns[column]; !ok {
			capabilities.PlanningStats = false
			break
		}
	}
	return capabilities, nil
}

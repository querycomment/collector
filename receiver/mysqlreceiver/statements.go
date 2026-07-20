// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"bytes"
	"container/heap"
	"context"
	_ "embed"
	"fmt"
	"text/template"
	"time"
)

//go:embed templates/queryMetrics.tmpl
var mysqlStatementsQueryTemplate string

var mysqlStatementsQueryTmpl = template.Must(
	template.New("mysqlStatementsQuery").Option("missingkey=error").Parse(mysqlStatementsQueryTemplate),
)

type mySQLStatementState struct {
	runTime int64
}

func mysqlStatementsQuery(capabilities mysqlStatementCapabilities, limit int, lookbackTime time.Duration) string {
	lookbackSeconds := int(lookbackTime / time.Second)
	if lookbackSeconds < 1 {
		lookbackSeconds = 1
	}
	var query bytes.Buffer
	if err := mysqlStatementsQueryTmpl.Execute(&query, struct {
		MySQL8DigestColumns bool
		Limit               int
		LookbackSeconds     int
	}{
		MySQL8DigestColumns: capabilities.mysql8DigestColumns,
		Limit:               limit,
		LookbackSeconds:     lookbackSeconds,
	}); err != nil {
		panic(fmt.Errorf("execute MySQL statement query template: %w", err))
	}
	return query.String()
}

func (s *mySQLScraper) readTopStatementRows(ctx context.Context) ([]mySQLStatementRow, error) {
	rows, err := s.db.QueryContext(ctx, s.statementsQuery)
	if err != nil {
		return nil, fmt.Errorf("collect MySQL query metrics: %w", err)
	}
	defer rows.Close()

	previous := s.state
	next := make(map[mySQLStatementKey]mySQLStatementState, s.cfg.QueryMetrics.CandidateLimit)
	top := make(mySQLStatementHeap, 0, s.cfg.QueryMetrics.Limit)
	for rows.Next() {
		var row mySQLStatementRow
		if err := row.scan(rows, s.statementCapabilities); err != nil {
			return nil, fmt.Errorf("scan MySQL query metrics: %w", err)
		}
		s.selectStatementRow(&top, next, previous, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate MySQL query metrics: %w", err)
	}
	s.state = next
	return []mySQLStatementRow(top), nil
}

func (s *mySQLScraper) selectStatementRows(rows []mySQLStatementRow) []mySQLStatementRow {
	previous := s.state
	next := make(map[mySQLStatementKey]mySQLStatementState, len(rows))
	top := make(mySQLStatementHeap, 0, s.cfg.QueryMetrics.Limit)
	for i := range rows {
		s.selectStatementRow(&top, next, previous, rows[i])
	}
	s.state = next
	return top
}

func (s *mySQLScraper) selectStatementRow(
	top *mySQLStatementHeap,
	next map[mySQLStatementKey]mySQLStatementState,
	previous map[mySQLStatementKey]mySQLStatementState,
	row mySQLStatementRow,
) {
	key := row.key()
	if prior, ok := previous[key]; ok {
		if row.runTime >= prior.runTime {
			row.runTimeDelta = row.runTime - prior.runTime
		} else {
			row.runTimeDelta = row.runTime
		}
	}
	next[key] = mySQLStatementState{runTime: row.runTime}
	top.add(row, s.cfg.QueryMetrics.Limit)
}

type mySQLStatementHeap []mySQLStatementRow

func (h *mySQLStatementHeap) Len() int           { return len(*h) }
func (h *mySQLStatementHeap) Less(i, j int) bool { return (*h)[i].runTimeDelta < (*h)[j].runTimeDelta }
func (h *mySQLStatementHeap) Swap(i, j int)      { (*h)[i], (*h)[j] = (*h)[j], (*h)[i] }

func (h *mySQLStatementHeap) Push(row any) {
	*h = append(*h, row.(mySQLStatementRow))
}

func (h *mySQLStatementHeap) Pop() any {
	rows := *h
	row := rows[len(rows)-1]
	*h = rows[:len(rows)-1]
	return row
}

func (h *mySQLStatementHeap) add(row mySQLStatementRow, limit int) {
	if limit <= 0 || row.runTimeDelta <= 0 {
		return
	}
	if h.Len() < limit {
		heap.Push(h, row)
		return
	}
	if row.runTimeDelta <= (*h)[0].runTimeDelta {
		return
	}
	(*h)[0] = row
	heap.Fix(h, 0)
}

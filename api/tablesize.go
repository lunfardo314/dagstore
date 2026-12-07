package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// Table sizes are measured on request only, at most one every tableSizePeriod, and kept in a file
// beside the database so a restart keeps them: dbstat reads every page of the table, which on
// spinning disks takes minutes, and SQLite cannot fold the WAL back into the database while that read
// is open. The per-page form of dbstat (no aggregate) is used because SQLite checks for interruption
// between its rows, so the deadline holds; the aggregate form walks a whole table in one step and
// once held the WAL for hours.
const tableSizePeriod = 10 * time.Minute

// tableSizeDeadline bounds one measurement; a variable for tests.
var tableSizeDeadline = 2 * time.Minute

type tableSizeEntry struct {
	Name        string    `json:"name"`
	Pages       int64     `json:"pages"`
	Bytes       int64     `json:"bytes"`
	UnusedBytes int64     `json:"unused_bytes"`
	MeasuredAt  time.Time `json:"measured_at"`
	Took        string    `json:"took"`
}

// tableSizer admits one measurement every tableSizePeriod and keeps the results.
type tableSizer struct {
	mu        sync.Mutex
	running   bool
	lastStart time.Time
	path      string // the cache file; empty keeps the results in memory only
	sizes     map[string]tableSizeEntry
}

func (t *tableSizer) load(path string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.path, t.sizes = path, make(map[string]tableSizeEntry)
	if data, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(data, &t.sizes)
	}
}

// admit reserves a measurement of name, or returns its cached entry and the seconds until one may
// start.
func (t *tableSizer) admit(name string, now time.Time) (ok bool, cached *tableSizeEntry, retryAfter int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, found := t.sizes[name]; found {
		cached = &e
		if now.Sub(e.MeasuredAt) < tableSizePeriod {
			return false, cached, 0
		}
	}
	if t.running || now.Sub(t.lastStart) < tableSizePeriod {
		wait := tableSizePeriod - now.Sub(t.lastStart)
		if t.running {
			wait = max(wait, tableSizeDeadline)
		}
		return false, cached, int(wait.Seconds()) + 1
	}
	t.running, t.lastStart = true, now
	return true, cached, 0
}

// done ends the running measurement, keeping its result when there is one.
func (t *tableSizer) done(e *tableSizeEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.running = false
	if e == nil {
		return
	}
	if t.sizes == nil {
		t.sizes = make(map[string]tableSizeEntry)
	}
	t.sizes[e.Name] = *e
	if t.path == "" {
		return
	}
	if data, err := json.MarshalIndent(t.sizes, "", " "); err == nil {
		if err = os.WriteFile(t.path+".tmp", data, 0o644); err == nil {
			err = os.Rename(t.path+".tmp", t.path)
		}
		if err != nil {
			slog.Warn("table sizes not saved", "err", err)
		}
	}
}

func (t *tableSizer) cached(name string) *tableSizeEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, ok := t.sizes[name]; ok {
		return &e
	}
	return nil
}

// tables lists the tables and indexes of the database, the names /table_size takes.
func (s *Server) tables(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := s.ctx(r)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT name, type, tbl_name FROM sqlite_schema WHERE type IN ('table', 'index') ORDER BY tbl_name, type DESC, name`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type entry struct {
		Name  string          `json:"name"`
		Type  string          `json:"type"`
		Table string          `json:"table"`
		Size  *tableSizeEntry `json:"size,omitempty"` // the last measurement, if any
	}
	ret := make([]entry, 0)
	for rows.Next() {
		var e entry
		if err = rows.Scan(&e.Name, &e.Type, &e.Table); err != nil {
			return err
		}
		e.Size = s.sizer.cached(e.Name)
		ret = append(ret, e)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	return writeJSON(w, map[string]any{"tables": ret,
		"note": "GET /table_size/{name} measures one, at most one measurement every " + tableSizePeriod.String() + "; the results are kept"})
}

// tableSize measures the pages one table or index takes.
func (s *Server) tableSize(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("name")
	var n int
	if err := s.db.QueryRowContext(r.Context(), `SELECT count(*) FROM sqlite_schema WHERE type IN ('table', 'index') AND name = ?`, name).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return notFound("no table or index %q: GET /tables lists them", name)
	}
	ok, cached, retry := s.sizer.admit(name, time.Now())
	if !ok {
		if cached != nil {
			return writeJSON(w, cached)
		}
		w.Header().Set("Retry-After", strconv.Itoa(retry))
		return &httpError{http.StatusTooManyRequests, "one table size is measured every " + tableSizePeriod.String() +
			": retry in " + strconv.Itoa(retry) + " s"}
	}
	var measured *tableSizeEntry
	defer func() { s.sizer.done(measured) }()
	ctx, cancel := context.WithTimeout(r.Context(), tableSizeDeadline)
	defer cancel()
	t := time.Now()
	var pages, bytes, unused sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT count(*), sum(pgsize), sum(unused) FROM dbstat WHERE name = ?`, name).Scan(&pages, &bytes, &unused)
	if err != nil {
		if ctx.Err() != nil && r.Context().Err() == nil {
			if cached != nil {
				return writeJSON(w, cached)
			}
			return &httpError{http.StatusGatewayTimeout, "not measured within " + tableSizeDeadline.String() + ": the table is too large to read in time"}
		}
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	measured = &tableSizeEntry{Name: name, Pages: pages.Int64, Bytes: bytes.Int64, UnusedBytes: unused.Int64,
		MeasuredAt: time.Now().UTC(), Took: time.Since(t).Round(time.Millisecond).String()}
	return writeJSON(w, measured)
}

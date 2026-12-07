package api

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lunfardo314/dagstore/store"
)

// Table sizes are measured on request, at most one every 10 minutes, and kept in a file beside the
// database: a table measured is then served from the cache, another one waits for the next slot, and
// a new server reads the file back.
func TestTableSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sizes.db")
	db, err := store.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cfg := DefaultConfig
	cfg.DBPath = path
	codec, err := store.LoadCodec(db)
	if err != nil {
		t.Fatal(err)
	}
	newServer := func() *Server { return New(db, cfg, &Libraries{alarmIndex: map[string]bool{}}, codec) }
	s := newServer()
	get := func(s *Server, path string) (int, map[string]any) {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		var v map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &v)
		return w.Code, v
	}

	if code, v := get(s, "/tables"); code != 200 || len(v["tables"].([]any)) == 0 {
		t.Fatalf("/tables: %d %v", code, v)
	}
	code, first := get(s, "/table_size/branch")
	if code != 200 || first["pages"].(float64) < 1 {
		t.Fatalf("/table_size/branch: %d %v", code, first)
	}
	if code, _ := get(s, "/table_size/no_such_table"); code != 404 {
		t.Errorf("unknown table: %d, want 404", code)
	}
	// the same table again: the cached value, the same measurement time
	if code, v := get(s, "/table_size/branch"); code != 200 || v["measured_at"] != first["measured_at"] {
		t.Errorf("cached: %d %v", code, v)
	}
	// another table within the period: refused with a retry time
	if code, _ := get(s, "/table_size/tx"); code != 429 {
		t.Errorf("second measurement within the period: %d, want 429", code)
	}
	// a new server reads the cache file back and lists the size with the table
	s2 := newServer()
	if code, v := get(s2, "/table_size/branch"); code != 200 || v["measured_at"] != first["measured_at"] {
		t.Errorf("after reload: %d %v", code, v)
	}
	_, v := get(s2, "/tables")
	found := false
	for _, e := range v["tables"].([]any) {
		m := e.(map[string]any)
		if m["name"] == "branch" && m["size"] != nil {
			found = true
		}
	}
	if !found {
		t.Errorf("/tables does not carry the cached size of branch")
	}

	// the slot frees after the period, and a stale cached entry is measured again
	var ts tableSizer
	now := time.Now()
	if ok, _, _ := ts.admit("a", now); !ok {
		t.Fatal("first refused")
	}
	if ok, _, retry := ts.admit("b", now.Add(time.Second)); ok || retry < 100 {
		t.Errorf("second while the first runs: admitted %v, retry %d s", ok, retry)
	}
	ts.done(&tableSizeEntry{Name: "a", MeasuredAt: now})
	if ok, cached, _ := ts.admit("a", now.Add(time.Minute)); ok || cached == nil {
		t.Errorf("fresh entry not served from the cache")
	}
	if ok, _, _ := ts.admit("b", now.Add(5*time.Minute)); ok {
		t.Errorf("admitted within the period")
	}
	if ok, cached, _ := ts.admit("a", now.Add(11*time.Minute)); !ok || cached == nil {
		t.Errorf("stale entry not measured again after the period")
	}
}

// The deadline interrupts the per-page form of dbstat part way through a table, which the aggregate
// form, reading the whole table in one step, would not allow.
func TestTableSizeDeadline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "big.db")
	db, err := store.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE big (v BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000)
		INSERT INTO big SELECT randomblob(2000) FROM n`); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig
	cfg.DBPath = path
	codec, err := store.LoadCodec(db)
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, cfg, &Libraries{alarmIndex: map[string]bool{}}, codec)
	defer func(d time.Duration) { tableSizeDeadline = d }(tableSizeDeadline)
	tableSizeDeadline = 5 * time.Millisecond

	start := time.Now()
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/table_size/big", nil))
	if w.Code != 504 {
		t.Errorf("status %d, want 504: %s", w.Code, w.Body.String())
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("returned after %v: the deadline did not interrupt the read", took)
	}
	// with time to finish, the same table is measured
	tableSizeDeadline = time.Minute
	s.sizer.lastStart = time.Time{}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/table_size/big", nil))
	if w.Code != 200 {
		t.Errorf("status %d, want 200: %s", w.Code, w.Body.String())
	}
}

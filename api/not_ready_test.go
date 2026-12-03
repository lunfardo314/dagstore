package api

import (
	"bytes"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger"
)

// Right after a start, /stats answers 503 with Retry-After until the first snapshot exists: a
// planned "not ready yet", logged at debug level, not as a server error.
func TestStatsNotReadyIsQuiet(t *testing.T) {
	ledger.InitWithTestingLedgerData()
	path := filepath.Join(t.TempDir(), "notready.db")
	db, err := store.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	codec, err := store.LoadCodec(db)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig
	cfg.DBPath = path
	s := New(db, cfg, &Libraries{alarmIndex: map[string]bool{}}, codec)

	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo})))
	defer slog.SetDefault(prev)

	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/stats", nil))
	if w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("/stats before the first snapshot: %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
	}
	if strings.Contains(logged.String(), "level=ERROR") || strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("the planned 503 was logged above debug: %s", logged.String())
	}
}

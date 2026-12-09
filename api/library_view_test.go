package api

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
)

// The dashboard's library viewer reads /library/{slot}: the stored library of that slot, else this
// build's, else not found; the upgrades table shows each activation slot's wall-clock start, which
// Info carries.
func TestLibraryEndpoint(t *testing.T) {
	ledger.InitWithTestingLedgerData()
	path := filepath.Join(t.TempDir(), "lib.db")
	db, err := store.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	codec, err := store.LoadCodec(db)
	if err != nil {
		t.Fatal(err)
	}
	libs := &Libraries{
		stored:     []store.Library{{ActivationSlot: 0, Hash: []byte{1}, JSON: []byte(`{"functions":[{"sym":"a"}]}`)}},
		built:      map[uint32][]byte{0: []byte(`{"x":1}`), 500: []byte(`{"functions":[{"sym":"b"}]}`)},
		builtHash:  map[uint32][]byte{0: {1}, 500: {2}},
		alarmIndex: map[string]bool{},
	}
	cfg := DefaultConfig
	cfg.DBPath = path
	s := New(db, cfg, libs, codec)

	get := func(url string) (int, string) {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		b, _ := io.ReadAll(w.Body)
		return w.Code, string(b)
	}
	if code, body := get("/library/0"); code != 200 || body != `{"functions":[{"sym":"a"}]}` {
		t.Errorf("slot 0: %d %s, want the stored library", code, body)
	}
	if code, body := get("/library/500"); code != 200 || !json.Valid([]byte(body)) || body != `{"functions":[{"sym":"b"}]}` {
		t.Errorf("slot 500: %d %s, want this build's library", code, body)
	}
	if code, _ := get("/library/600"); code != 404 {
		t.Errorf("slot 600: %d, want 404", code)
	}
	if code, _ := get("/library/x"); code != 400 {
		t.Errorf("slot x: %d, want 400", code)
	}

	info := libs.Info()
	if len(info) != 2 || !info[1].ActivationTime.Equal(ledger.ClockTime(base.T(500, 0))) || info[1].ActivationTime.Location().String() != "UTC" {
		t.Errorf("info %+v: want slot 500's start in UTC", info)
	}
}

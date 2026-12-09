package api

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/easyfl"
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
	libs.built[700] = []byte(`{"functions":[{"sym":"f","source":"if(lessThan($0,$1),$0,$1)"},{"sym":"e"}]}`)
	if code, body := get("/library/700/function/f"); code != 200 || !strings.Contains(body, `"formatted":"if(lessThan($0,$1),$0,$1)"`) {
		t.Errorf("source of f: %d %s", code, body)
	}
	if code, _ := get("/library/700/function/e"); code != 404 {
		t.Errorf("embedded e: %d, want 404", code)
	}
	if code, _ := get("/library/700/function/zz"); code != 404 {
		t.Errorf("unknown zz: %d, want 404", code)
	}
	delete(libs.built, 700)
	if code, _ := get("/library/x"); code != 400 {
		t.Errorf("slot x: %d, want 400", code)
	}

	info := libs.Info()
	if len(info) != 2 || !info[1].ActivationTime.Equal(ledger.ClockTime(base.T(500, 0))) || info[1].ActivationTime.Location().String() != "UTC" {
		t.Errorf("info %+v: want slot 500's start in UTC", info)
	}
}

// The source viewer's formatting keeps the meaning on the ledger's own library: every function with
// an EasyFL source, formatted as the viewer serves it, compiles to the bytecode the library holds.
func TestLibrarySourceFormatting(t *testing.T) {
	ledger.InitWithTestingLedgerData()
	lib := ledger.L(0)
	var parsed struct {
		Functions []struct {
			Sym, Source, Bytecode string
		}
	}
	if err := json.Unmarshal(easyfl.ToJSON(lib.Library, true, false), &parsed); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, f := range parsed.Functions {
		if f.Source == "" {
			continue
		}
		out, err := easyfl.FormatSource(f.Source, sourceWidth)
		if err != nil {
			t.Fatalf("%s: %v", f.Sym, err)
		}
		got, _, err := lib.ExpressionSourceToBytecode(strings.Join(strings.Fields(out), ""))
		if err != nil || hex.EncodeToString(got) != f.Bytecode {
			t.Errorf("%s: formatted source compiles to %x (%v), want %s", f.Sym, got, err, f.Bytecode)
		}
		n++
	}
	if n < 100 {
		t.Fatalf("only %d functions with a source", n)
	}
}

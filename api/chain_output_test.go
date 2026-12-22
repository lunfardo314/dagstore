package api

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/lunfardo314/dagstore/store"
)

// A sequencer chain has an output in nearly every slot: the lookup of one of them must go by the
// slot, not read the chain from its origin.
func TestChainOutputOfUsesSlot(t *testing.T) {
	db, err := store.Create(filepath.Join(t.TempDir(), "chain.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`EXPLAIN QUERY PLAN `+chainOutputSelect+chainOutputOfWhere, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err = rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(detail, "SEARCH co ") {
			plan = append(plan, detail)
		}
	}
	if len(plan) != 1 || !strings.Contains(plan[0], "slot=?") {
		t.Errorf("the chain output is not looked up by its slot: %q", plan)
	}
}

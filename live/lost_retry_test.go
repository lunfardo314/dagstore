package live

import (
	"testing"

	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/base"
)

// A lost record put back to pending by RetryLost (the -retry_lost flag) loses its rounds and is
// pulled again from the next start: restore schedules a pull for every pending missing record. A
// lost row without a missing record, as a lineage pull left it before the fix, is put back too.
// The heartbeat's lost count, read through the missing table, follows.
func TestRetryLost(t *testing.T) {
	f := newForkNode(t, "lost")
	n := f.n
	var txid base.TransactionID
	copy(txid[:], forkTxID("Z120"))
	res, err := n.exec(`INSERT INTO tx(txid, slot, tick, state) VALUES (?, 120, 0, ?)`, txid[:], store.StateLost)
	must(t, err)
	id, _ := res.LastInsertId()
	_, err = n.exec(`INSERT INTO missing(tx, rounds, tried) VALUES (?, 3, 'round 3: a, b')`, id)
	must(t, err)
	// a lost branch the lineage asked for, declared lost before such rows got a missing record
	var orphanLost base.TransactionID
	copy(orphanLost[:], forkTxID("Z130"))
	_, err = n.exec(`INSERT INTO tx(txid, slot, tick, state) VALUES (?, 130, 0, ?)`, orphanLost[:], store.StateLost)
	must(t, err)
	lostCount := func() (c int64) {
		must(t, n.queryRow(`SELECT count(*) FROM missing m CROSS JOIN tx t ON t.id = m.tx WHERE t.state = ?`, store.StateLost).Scan(&c))
		return
	}
	if lostCount() != 1 {
		t.Fatalf("setup: no lost record")
	}
	must(t, n.tx.Commit())

	k, err := RetryLost(n.db)
	must(t, err)
	if k != 2 {
		t.Fatalf("RetryLost put back %d records, want 2", k)
	}
	must(t, n.begin())
	if lostCount() != 0 {
		t.Errorf("a lost record remains")
	}
	var rounds int
	must(t, n.queryRow(`SELECT rounds FROM missing WHERE tx = ?`, id).Scan(&rounds))
	if rounds != 0 {
		t.Errorf("rounds %d after the retry, want 0", rounds)
	}
	n.pulls = make(map[base.TransactionID]*pullState)
	must(t, n.restore())
	for _, id := range []base.TransactionID{txid, orphanLost} {
		if _, ok := n.pulls[id]; !ok {
			t.Errorf("%s put back is not scheduled for a pull at start", id.StringShort())
		}
	}
}

package live

import (
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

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

// A start finding a feeder the store has not had puts the lost transactions back to pending; a
// start with the same feeders does not.
func TestRetryLostOnNewFeeders(t *testing.T) {
	n := newForkNode(t, "newfeeders").n
	must(t, n.tx.Commit())
	lost := func() (c int64) {
		must(t, n.db.QueryRow(`SELECT count(*) FROM tx WHERE state = ?`, store.StateLost).Scan(&c))
		return
	}
	addLost := func(name string, slot uint32) {
		_, err := n.db.Exec(`INSERT INTO tx(txid, slot, tick, state) VALUES (?, ?, 0, ?)`, forkTxID(name), slot, store.StateLost)
		must(t, err)
	}
	n.feeders = []*feeder{{id: peer.ID("a")}, {id: peer.ID("b")}}
	addLost("Z120", 120)
	must(t, n.retryLostOnNewFeeders()) // the first start with a feeder list: retried
	if lost() != 0 {
		t.Fatalf("first start: %d still lost", lost())
	}
	addLost("Z121", 121)
	must(t, n.retryLostOnNewFeeders()) // same feeders: left lost
	if lost() != 1 {
		t.Errorf("same feeders: %d lost, want 1", lost())
	}
	n.feeders = append(n.feeders, &feeder{id: peer.ID("c")})
	must(t, n.retryLostOnNewFeeders()) // a new feeder: retried
	if lost() != 0 {
		t.Errorf("new feeder: %d still lost", lost())
	}
}

// A branch sealed with a gap gets its gaps counted again when the missing transaction arrives and
// the walk resumes: with nothing else missing it is sealed without gaps.
func TestSealedGapFilled(t *testing.T) {
	f := newForkNode(t, "gapfilled")
	n := f.n
	f.follow(t, "A300")
	f.walkAll(t)
	// X120 was lost: A120 waited on it and was sealed with one gap
	x, b := f.ids["X120"], f.ids["A120"]
	_, err := n.exec(`UPDATE tx SET state = ?, confirming_branch = NULL WHERE id = ?`, store.StateLost, x)
	must(t, err)
	_, err = n.exec(`INSERT INTO waiting(tx, branch) VALUES (?, ?)`, x, b)
	must(t, err)
	_, err = n.exec(`UPDATE branch SET gaps = 1 WHERE tx = ?`, b)
	must(t, err)
	// found by a retry: stored and linked, then the waiting walk resumes
	_, err = n.exec(`UPDATE tx SET state = ? WHERE id = ?`, store.StateLinked, x)
	must(t, err)
	must(t, n.resumeWaiting(x))
	var gaps int
	var sealed bool
	must(t, n.queryRow(`SELECT gaps, sealed FROM branch WHERE tx = ?`, b).Scan(&gaps, &sealed))
	if gaps != 0 || !sealed {
		t.Errorf("after the gap was filled: sealed %v, gaps %d; want sealed, 0", sealed, gaps)
	}
	if got := f.confirmedBy(t, "X120"); got != "A120" {
		t.Errorf("X120 confirmed by %q, want A120", got)
	}
}

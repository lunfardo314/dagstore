package live

import (
	"database/sql"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/peering"
)

// A feeder's txstore can have holes. An answer to a branch list request with a run of empty slots
// sends the same range to the next feeder, and the lists merge; the fetch moves on once a feeder
// fills the run, or once every feeder has answered.
func TestBranchListUnion(t *testing.T) {
	n := newForkNode(t, "union").n
	n.feeders = []*feeder{{id: peer.ID("a")}, {id: peer.ID("b")}}
	f := &n.branchFetch
	f.done, f.next, f.target, f.inFlight = false, 1000, 1149, true

	entries := func(slots ...uint32) []peering.BranchListEntry {
		var ret []peering.BranchListEntry
		for _, s := range slots {
			var e peering.BranchListEntry
			binary.BigEndian.PutUint32(e.Branch[:], s)
			e.Branch[10] = 1
			binary.BigEndian.PutUint32(e.Predecessor[:], s-1)
			ret = append(ret, e)
		}
		return ret
	}
	all := func(from, to uint32, skipFrom, skipTo uint32) []uint32 {
		var ret []uint32
		for s := from; s <= to; s++ {
			if s < skipFrom || s > skipTo {
				ret = append(ret, s)
			}
		}
		return ret
	}
	// the first feeder lists nothing in 1050..1099: the range goes to the next feeder
	must(t, n.onBranchList(peer.ID("a"), peering.BranchListReply{FromSlot: 1000, ToSlot: 1149, Last: true, Entries: entries(all(1000, 1149, 1050, 1099)...)}))
	if f.next != 1000 || f.answered != 1 {
		t.Fatalf("after an answer with an empty run: next %d, answered %d; want the same range asked again", f.next, f.answered)
	}
	// the second fills it: the fetch moves on, and the table holds the union
	f.inFlight = true
	must(t, n.onBranchList(peer.ID("b"), peering.BranchListReply{FromSlot: 1000, ToSlot: 1149, Last: true, Entries: entries(all(1040, 1110, 0, 0)...)}))
	if f.next != 1150 || f.answered != 0 {
		t.Fatalf("after the second answer: next %d, answered %d; want 1150, 0", f.next, f.answered)
	}
	var rows int
	must(t, n.queryRow(`SELECT count(*) FROM branch WHERE slot BETWEEN 1000 AND 1149`).Scan(&rows))
	if rows != 150 {
		t.Errorf("%d branches in 1000..1149, want 150: the union of both answers", rows)
	}
	// a run every feeder leaves empty is accepted after both answered
	f.next, f.target, f.inFlight = 1150, 1299, true
	for _, from := range []peer.ID{"a", "b"} {
		f.inFlight = true
		must(t, n.onBranchList(from, peering.BranchListReply{FromSlot: 1150, ToSlot: 1299, Last: true, Entries: entries(all(1150, 1299, 1200, 1220)...)}))
	}
	if f.next != 1300 {
		t.Errorf("a run every feeder leaves empty held the fetch: next %d", f.next)
	}
	// each feeder's empty runs where the other listed branches are its holes, and pulls skip it
	// there; the run both left empty (1200..1220) is the network's, no hole
	a, b := n.feeders[0], n.feeders[1]
	if !slices.Equal(a.holes, []slotRange{{1050, 1099}}) {
		t.Errorf("feeder a holes %v, want [1050..1099]", a.holes)
	}
	if !slices.Equal(b.holes, []slotRange{{1000, 1039}, {1111, 1149}}) {
		t.Errorf("feeder b holes %v, want [1000..1039 1111..1149]", b.holes)
	}
	if !a.inHole(1070) || a.inHole(1100) || a.inHole(1210) {
		t.Errorf("feeder a: inHole wrong around its hole")
	}
	// the holes survive a restart: the branch list is fetched once
	a.holes, b.holes = nil, nil
	must(t, n.loadHoles())
	if len(a.holes) != 1 || len(b.holes) != 2 {
		t.Errorf("holes after reload: a %v, b %v", a.holes, b.holes)
	}
	// adjacent ranges, as consecutive requests find them, merge into one
	c := &feeder{}
	c.addHole(100, 249)
	if c.addHole(250, 399) || !slices.Equal(c.holes, []slotRange{{100, 399}}) {
		t.Errorf("adjacent holes did not merge: %v", c.holes)
	}
	// single empty slots, as the network leaves, do not ask again
	if _, _, ok := emptyRun(map[uint32]struct{}{1: {}, 3: {}, 5: {}}, 1, 6); ok {
		t.Errorf("single empty slots taken for a run")
	}
}

// The first numbering of the canonical lineage walks back from the LRB. When it meets a branch of
// the lineage that is not stored, the starting branch depends on why: still pending a pull in
// slots a feeder holds, it waits; lost on every feeder, the history starts above it; older than
// every feeder's txstore, it is the lineage's end and is marked pruned.
func TestFirstNumberingGap(t *testing.T) {
	gap := func(t *testing.T, name string, state int, feederOldest uint32) (*forkNode, int64) {
		f := newForkNode(t, name)
		n := f.n
		n.branchFetch.feederOldest = feederOldest
		// A150 is a hole in the branch table: no branch row, no bytes
		_, err := n.exec(`DELETE FROM branch WHERE tx = ?`, f.ids["A150"])
		must(t, err)
		_, err = n.exec(`UPDATE tx SET state = ? WHERE id = ?`, state, f.ids["A150"])
		must(t, err)
		return f, f.ids["A150"]
	}
	start := func(f *forkNode) uint32 {
		v, err := f.n.metaTxID("starting_branch")
		must(t, err)
		if v == nil {
			return 0
		}
		return v.Slot()
	}

	t.Run("pending", func(t *testing.T) {
		f, hole := gap(t, "pending", store.StateMissing, 1)
		f.follow(t, "A300")
		if s := start(f); s != 0 || f.n.lineageWait != hole {
			t.Fatalf("starting branch at %d, waiting for %d; want none yet, waiting for the hole", s, f.n.lineageWait)
		}
		var hid base.TransactionID
		copy(hid[:], forkTxID("A150"))
		if p := f.n.pulls[hid]; p == nil || !p.lineage {
			t.Errorf("the missing lineage branch is not pulled first")
		}
		// lost after every round on every feeder: the history starts above it, the hole stays lost
		_, err := f.n.exec(`UPDATE tx SET state = ? WHERE id = ?`, store.StateLost, hole)
		must(t, err)
		f.follow(t, "A300")
		if s := start(f); s != 151 {
			t.Errorf("starting branch at %d after the hole was lost, want 151", s)
		}
		if st := txState(t, f.n, hole); st != store.StateLost {
			t.Errorf("the lost hole is now in state %d", st)
		}
	})
	t.Run("below every feeder", func(t *testing.T) {
		f, hole := gap(t, "below", store.StateMissing, 200)
		f.follow(t, "A300")
		if s := start(f); s != 151 {
			t.Errorf("starting branch at %d, want 151: below every feeder's txstore the lineage ends", s)
		}
		if st := txState(t, f.n, hole); st != store.StatePruned {
			t.Errorf("the predecessor of the start is in state %d, want pruned", st)
		}
	})
}

func txState(t *testing.T, n *Node, id int64) (state int) {
	var s sql.NullInt64
	must(t, n.queryRow(`SELECT state FROM tx WHERE id = ?`, id).Scan(&s))
	return int(s.Int64)
}

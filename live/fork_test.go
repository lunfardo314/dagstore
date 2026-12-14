package live

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lunfardo314/dagstore"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/util/ingate"
)

// A real fork (SPEC.md section 6.6) on a synthetic branch table, no transaction bytes: everything
// is stored linked, so the walk only follows edges. Two lineages share slots 1..100 (A) and split
// there: A goes on to slot 300, B, from A's slot 100, too. Each branch spends its predecessor's
// output and endorses a plain transaction of its slot; plain transactions X are endorsed by both
// lineages, Y by B only. A losing branch L forks off A at slot 149.
//
// One dagstore follows A until it is canonical up to slot 236, then the feeders' LRB moves to B's
// tip. Another follows B from the start. After the renumbering both must hold exactly the same
// canonical lineage, confirmations and sealed tip, and a restart must resume where the walk stands.
// Only the store that switched holds a fork: the stretch of A it had numbered canonical, A101 to
// A236, abandoned as it was. The losing branch L is a competitor in both, never a fork.
func TestRealFork(t *testing.T) {
	switched := newForkNode(t, "switched")
	switched.follow(t, "A300")
	switched.walkAll(t)
	if got := switched.confirmedBy(t, "X200"); got != "A200" {
		t.Fatalf("before the fork X200 is confirmed by %q, want A200", got)
	}
	switched.follow(t, "B300")
	switched.walkAll(t)

	fresh := newForkNode(t, "fresh")
	fresh.follow(t, "B300")
	fresh.walkAll(t)

	for _, tx := range []string{"X50", "X101", "X200", "Y150", "A50", "A101", "A200", "B120", "L150"} {
		if a, b := switched.confirmedBy(t, tx), fresh.confirmedBy(t, tx); a != b {
			t.Errorf("%s confirmed by %q after the fork, %q when following B from the start", tx, a, b)
		}
	}
	if got := switched.confirmedBy(t, "X200"); got != "B200" {
		t.Errorf("X200 confirmed by %q, want B200", got)
	}
	if got := switched.confirmedBy(t, "A200"); got != "" {
		t.Errorf("A200 confirmed by %q, want none", got)
	}
	for _, q := range []struct{ name, query string }{
		{"canonical lineage", `SELECT t.txid FROM branch b JOIN tx t ON t.id = b.tx WHERE b.canonical_no IS NOT NULL ORDER BY b.canonical_no`},
		{"confirmations", `SELECT t.txid || c.txid FROM tx t JOIN tx c ON c.id = t.confirming_branch ORDER BY t.txid`},
		{"sealed tip", `SELECT value FROM meta WHERE key IN ('sealed_tip', 'canonical_tip') ORDER BY key`},
	} {
		a, b := switched.strings(t, q.query), fresh.strings(t, q.query)
		if !slices.Equal(a, b) {
			t.Errorf("%s differ: %d rows after the fork, %d following B from the start\n%q\n%q", q.name, len(a), len(b), a, b)
		}
	}
	// the store that switched holds one abandoned fork: A101..A236 from A100, every branch of it in it
	forks := func(f *forkNode) []string {
		return f.strings(t, `SELECT tp.txid || fp.txid || f.length FROM fork f JOIN tx tp ON tp.id = f.tip JOIN tx fp ON fp.id = f.fork_point`)
	}
	if got := forks(switched); len(got) != 1 || got[0] != string(forkTxID("A236"))+string(forkTxID("A100"))+"136" {
		t.Errorf("forks after the switch: %q, want one: A236 from A100, length 136", got)
	}
	var members int
	must(t, switched.n.queryRow(`SELECT count(*) FROM branch WHERE fork IS NOT NULL`).Scan(&members))
	if members != 136 {
		t.Errorf("%d branches in the abandoned fork, want 136", members)
	}
	if got := forks(fresh); len(got) != 0 {
		t.Errorf("forks following B from the start: %q, want none", got)
	}

	walkedNo, walkedSlot := switched.n.walkedNo, switched.n.walkedSlot
	must(t, switched.n.restore())
	if switched.n.walkedNo != walkedNo || switched.n.walkedSlot != walkedSlot {
		t.Errorf("after a restart the walk stands at %d (slot %d), before at %d (slot %d)",
			switched.n.walkedNo, switched.n.walkedSlot, walkedNo, walkedSlot)
	}
}

type forkNode struct {
	n   *Node
	ids map[string]int64
}

// forkTxID makes a txid for a name such as "A120": the slot from the digits, the rest from the
// whole name, so that each name is one transaction.
func forkTxID(name string) []byte {
	var slot uint32
	_, _ = fmt.Sscanf(name[1:], "%d", &slot)
	id := make([]byte, base.TransactionIDLength)
	binary.BigEndian.PutUint32(id, slot)
	copy(id[6:], name)
	return id
}

func newForkNode(t *testing.T, name string) *forkNode {
	db, err := store.Create(filepath.Join(t.TempDir(), name+".db"))
	must(t, err)
	t.Cleanup(func() { _ = db.Close() })
	codec, err := store.LoadCodec(db)
	must(t, err)
	params := dagstore.DefaultParams
	params.CanonicalDepthSlots = 64
	n := &Node{db: db, params: params, codec: codec, pulls: make(map[base.TransactionID]*pullState),
		gate: ingate.New[base.TransactionID](time.Hour, 1000, 10000), oracleWaiting: make(map[base.TransactionID]oracleMsg)}
	n.branchFetch.started, n.branchFetch.done = true, true
	must(t, n.begin())
	f := &forkNode{n: n, ids: make(map[string]int64)}

	tx := func(name string, kind int) int64 {
		res, err := n.exec(`INSERT INTO tx(txid, slot, tick, kind, state, parsed, sig_checked) VALUES (?, ?, 0, ?, ?, 1, 1)`,
			forkTxID(name), binary.BigEndian.Uint32(forkTxID(name)), kind, store.StateLinked)
		must(t, err)
		id, _ := res.LastInsertId()
		f.ids[name] = id
		return id
	}
	branch := func(name, pred string, endorsed ...string) {
		id := tx(name, store.KindBranch)
		var p any
		if pred != "" {
			p = f.ids[pred]
			_, err := n.exec(`INSERT INTO input(tx, idx, producer, out_idx) VALUES (?, 0, ?, 0)`, id, p)
			must(t, err)
		}
		for i, e := range endorsed {
			_, err := n.exec(`INSERT INTO endorsement(tx, idx, endorsed) VALUES (?, ?, ?)`, id, i, f.ids[e])
			must(t, err)
		}
		_, err := n.exec(`INSERT INTO branch(tx, slot, predecessor) VALUES (?, ?, ?)`, id, binary.BigEndian.Uint32(forkTxID(name)), p)
		must(t, err)
	}
	for s := 1; s <= 300; s++ {
		tx(fmt.Sprintf("X%d", s), store.KindPlain)
		pred := ""
		if s > 1 {
			pred = fmt.Sprintf("A%d", s-1)
		}
		branch(fmt.Sprintf("A%d", s), pred, fmt.Sprintf("X%d", s))
		if s > 100 {
			tx(fmt.Sprintf("Y%d", s), store.KindPlain)
			bp := fmt.Sprintf("B%d", s-1)
			if s == 101 {
				bp = "A100"
			}
			branch(fmt.Sprintf("B%d", s), bp, fmt.Sprintf("X%d", s), fmt.Sprintf("Y%d", s))
		}
		if s == 150 {
			branch("L150", "A149")
		}
	}
	must(t, n.tx.Commit())
	must(t, n.begin())
	return f
}

// follow takes the named branch as the feeders' LRB.
func (f *forkNode) follow(t *testing.T, lrb string) {
	id, err := base.TransactionIDFromBytes(forkTxID(lrb))
	must(t, err)
	f.n.lrb = &id
	must(t, f.n.updateCanonical())
}

// walkAll walks and seals until nothing moves.
func (f *forkNode) walkAll(t *testing.T) {
	for i := 0; i < 100; i++ {
		before := f.n.walkedNo
		must(t, f.n.walkStep())
		must(t, f.n.sealStep())
		must(t, f.n.tx.Commit())
		must(t, f.n.begin())
		if f.n.walkedNo == before && i > 2 {
			return
		}
	}
}

func (f *forkNode) confirmedBy(t *testing.T, name string) string {
	var c sql.NullString
	must(t, f.n.queryRow(`SELECT c.txid FROM tx t LEFT JOIN tx c ON c.id = t.confirming_branch WHERE t.txid = ?`, forkTxID(name)).Scan(&c))
	if !c.Valid {
		return ""
	}
	b := []byte(c.String)
	return string(b[6:][:clen(b[6:])])
}

func clen(b []byte) int {
	for i, c := range b {
		if c == 0 {
			return i
		}
	}
	return len(b)
}

func (f *forkNode) strings(t *testing.T, query string) []string {
	rows, err := f.n.query(query)
	must(t, err)
	defer rows.Close()
	var ret []string
	for rows.Next() {
		var s []byte
		must(t, rows.Scan(&s))
		ret = append(ret, string(s))
	}
	must(t, rows.Err())
	return ret
}

// Losing branches below the purge floor are counted on the canonical branch of their slot and
// deleted (SPEC.md section 6.5). Lineage B loses to A here; as in a live store, its branches were
// never walked, so they have no edges. With the canonical tip at A236 and OrphanPurgeSlots 50, the
// floor is slot 186: B101..B185 and L150 go, A150 counting two competitors and the other A
// branches of those slots one. B185's transaction stays, since B186, above the floor, names it as
// its predecessor; nothing at or above the floor is touched.
func TestLosingBranchesPurged(t *testing.T) {
	f := newForkNode(t, "losing")
	n := f.n
	n.params.OrphanPurgeSlots = 50
	for s := 101; s <= 300; s++ {
		id := f.ids[fmt.Sprintf("B%d", s)]
		for _, q := range []string{`DELETE FROM input WHERE tx = ?`, `DELETE FROM endorsement WHERE tx = ?`, `UPDATE tx SET state = 1 WHERE id = ?`} {
			_, err := n.exec(q, id)
			must(t, err)
		}
	}
	for _, q := range []string{`DELETE FROM input WHERE tx = ?`, `UPDATE tx SET state = 1 WHERE id = ?`} {
		_, err := n.exec(q, f.ids["L150"])
		must(t, err)
	}
	// oracle data is deleted with its branch: L150's goes, A150's stays
	for _, name := range []string{"L150", "A150"} {
		_, err := n.exec(`INSERT INTO branch_oracle(branch, bytes) VALUES (?, ?)`, f.ids[name], []byte{1, 2, 3})
		must(t, err)
	}
	f.follow(t, "A300")
	must(t, n.purgeOrphans())

	var oracleLeft []int64
	rs, err := n.tx.Query(`SELECT branch FROM branch_oracle`)
	must(t, err)
	for rs.Next() {
		var id int64
		must(t, rs.Scan(&id))
		oracleLeft = append(oracleLeft, id)
	}
	must(t, rs.Close())
	if len(oracleLeft) != 1 || oracleLeft[0] != f.ids["A150"] {
		t.Errorf("oracle data left %v, want only A150's (%d)", oracleLeft, f.ids["A150"])
	}

	competitors := func(name string) (c int) {
		must(t, n.queryRow(`SELECT competitors FROM branch WHERE tx = ?`, f.ids[name]).Scan(&c))
		return
	}
	if c := competitors("A150"); c != 2 {
		t.Errorf("A150 counts %d competitors, want 2 (B150, L150)", c)
	}
	if c := competitors("A120"); c != 1 {
		t.Errorf("A120 counts %d competitors, want 1", c)
	}
	if c := competitors("A200"); c != 0 {
		t.Errorf("A200, above the floor, counts %d competitors, want 0", c)
	}
	rows := func(q string) (c int) {
		must(t, n.queryRow(q).Scan(&c))
		return
	}
	if c := rows(`SELECT count(*) FROM branch WHERE canonical_no IS NULL AND slot < 186`); c != 0 {
		t.Errorf("%d losing branches below the floor remain", c)
	}
	// A237..A300, above the canonical tip, are not numbered yet: counted separately
	if c := rows(`SELECT count(*) FROM branch WHERE canonical_no IS NULL AND slot >= 186`); c != 115+64 {
		t.Errorf("%d unnumbered branches at or above the floor, want 179 (B186..B300, A237..A300)", c)
	}
	exists := func(name string) bool {
		var one int
		return n.queryRow(`SELECT 1 FROM tx WHERE id = ?`, f.ids[name]).Scan(&one) == nil
	}
	if exists("B120") || exists("L150") {
		t.Errorf("transactions of purged losing branches remain")
	}
	if !exists("B185") {
		t.Errorf("B185 deleted though B186 names it as its predecessor")
	}
	if c := rows(`SELECT count(*) FROM branch b LEFT JOIN tx t ON t.id = b.predecessor WHERE b.predecessor IS NOT NULL AND t.id IS NULL`); c != 0 {
		t.Errorf("%d branches with a dangling predecessor", c)
	}
}

package live

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/lunfardo314/dagstore"
	"github.com/lunfardo314/dagstore/api"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/global"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/ledger/transaction"
	"github.com/lunfardo314/proxima/peering"
	"github.com/lunfardo314/unitrie/adaptors/badger_adaptor"
)

// TestHistoryStream checks the first sync of a replica by history stream (SPEC.md section 5.4).
// Source A is fed a slot range of real history and seals it while replica B is not running, so
// nothing reaches B by push. A's declared feeder is a third, empty dagstore C, there only to answer
// A's lineage requests as a feeder would; it is stopped once A has sealed. Then B starts empty
// with A as its only feeder and must catch up: the
// lineage by lineage requests, the transactions mostly by history stream, the rest by pull. B must
// end with the same canonical lineage, confirmations, kept transactions and sealed tip as A, and
// the log gives the stream's rate. Environment as TestReplay; DAGSTORE_STREAM_SLOTS (default 600)
// slots from DAGSTORE_REPLAY_FROM.
func TestHistoryStream(t *testing.T) {
	txstorePath, importedPath := os.Getenv("DAGSTORE_REPLAY_TXSTORE"), os.Getenv("DAGSTORE_REPLAY_IMPORTED")
	if txstorePath == "" || importedPath == "" {
		t.Skip("DAGSTORE_REPLAY_TXSTORE and DAGSTORE_REPLAY_IMPORTED not set")
	}
	from, slots := envUint(t, "DAGSTORE_REPLAY_FROM", 225000), envUint(t, "DAGSTORE_STREAM_SLOTS", 600)
	imported, err := store.OpenReadOnly(importedPath, 2)
	must(t, err)
	defer imported.Close()
	libs, err := store.LoadLibraries(imported)
	must(t, err)
	txDB, err := badger.Open(badger.DefaultOptions(txstorePath).WithReadOnly(true).WithLogger(nil))
	must(t, err)
	defer txDB.Close()
	src := badger_adaptor.New(txDB)

	params := dagstore.DefaultParams
	params.CanonicalDepthSlots = 64
	params.HeartbeatPeriod = 2 * time.Second
	params.MissingRetryInterval = 10 * time.Second
	params.HistoryStreamSlots = 100 // several ranges over the test's slots
	type ds struct {
		n   *Node
		env *global.Global
		rdb *sql.DB
	}
	dir := t.TempDir()
	mk := func(i int) ds {
		path := filepath.Join(dir, fmt.Sprintf("ds%d.db", i))
		db, err := store.Create(path)
		must(t, err)
		must(t, store.SaveLibraries(db, libs))
		ll, err := api.LoadLedger(db)
		must(t, err)
		codec, err := store.LoadCodec(db)
		must(t, err)
		rdb, err := store.OpenReadOnly(path, 4)
		must(t, err)
		cfg := peering.MakeConfigFor(3, i)
		// A (peer0) feeds B (peer1) and is fed by C (peer2); B and C are fed by A. C declares A as a
		// dagstore it feeds too: a feeder answers lineage requests only from those
		cfg.Feeders = []string{"peer0"}
		switch i {
		case 0:
			cfg.Feeders, cfg.DAGStores = []string{"peer2"}, []string{"peer1"}
		case 2:
			cfg.DAGStores = []string{"peer0"}
		}
		env := global.NewDefault()
		n, err := newNode(db, rdb, env, params, ll, codec, "", cfg)
		must(t, err)
		return ds{n, env, rdb}
	}
	meta := func(d ds, key string) string {
		var v []byte
		_ = d.rdb.QueryRow(`SELECT value FROM meta WHERE key = ?`, key).Scan(&v)
		return string(v)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 2)

	// A alone: fed as fast as its intake takes it, with the heaviest branch of each slot as its
	// feeders' LRB, until it has sealed everything
	a, c := mk(0), mk(2)
	go func() { done <- a.n.Run(ctx) }()
	ctxC, cancelC := context.WithCancel(context.Background())
	doneC := make(chan error, 1)
	go func() { doneC <- c.n.Run(ctxC) }()
	time.Sleep(3 * time.Second) // peering connects
	bID := a.n.feeders[0].id
	t0 := time.Now()
	fed := 0
	var lastLRB base.TransactionID
	for s := from; s < from+slots; s++ {
		var heaviest *base.TransactionID
		var heaviestCov uint64
		src.Iterator(base.Slot2Bytes(s)).Iterate(func(k, v []byte) bool {
			if len(k) != base.TransactionIDLength {
				return true // a branch's oracle data, under txid || 'O'
			}
			tx, err := transaction.Parse(v)
			if err != nil {
				return false
			}
			a.n.in <- received{tx: tx, txid: tx.ID(), raw: v}
			fed++
			if stem := store.Stem(tx); stem != nil && stem.TotalCoverage > heaviestCov {
				id := tx.ID()
				heaviest, heaviestCov = &id, stem.TotalCoverage
			}
			return true
		})
		if heaviest != nil {
			lastLRB = *heaviest
			a.n.lineage <- lrbMsg{from: bID, r: peering.LRBReply{LRB: lastLRB, OldestSlot: from}}
		}
	}
	deadline := time.Now().Add(3 * time.Minute)
	for meta(a, "sealed_tip") == "" || meta(a, "sealed_tip") != meta(a, "canonical_tip") {
		if time.Now().After(deadline) {
			f := a.n.branchFetch
			t.Fatalf("A did not seal what it was fed: canonical tip %x, sealed tip %x, walked slot %d, start slot %d, pulls %d, lrb %v; branch fetch started %v done %v next %d target %d",
				meta(a, "canonical_tip"), meta(a, "sealed_tip"), a.n.walkedSlot, a.n.startSlot, len(a.n.pulls), a.n.lrb != nil, f.started, f.done, f.next, f.target)
		}
		// the LRB again, as a feeder answers the LRB poll: the canonical numbering runs on each answer,
		// and the first one waits for the branch-list fetch
		a.n.lineage <- lrbMsg{from: bID, r: peering.LRBReply{LRB: lastLRB, OldestSlot: from}}
		time.Sleep(time.Second)
	}
	cancelC()
	must(t, <-doneC)
	c.env.Stop()
	var lo, hi uint32
	must(t, a.rdb.QueryRow(`SELECT min(slot), max(slot) FROM branch WHERE canonical_no IS NOT NULL`).Scan(&lo, &hi))
	keptA := keptInSlots(t, a.rdb, lo, hi)
	t.Logf("A: fed %d transactions over %d slots, sealed %d..%d with %d kept, in %v", fed, slots, lo, hi, keptA, time.Since(t0).Round(time.Second))

	// B starts empty and learns everything from A
	b := mk(1)
	go func() { done <- b.n.Run(ctx) }()
	t1 := time.Now()
	deadline = time.Now().Add(10 * time.Minute)
	for meta(b, "sealed_tip") != meta(a, "sealed_tip") || keptInSlots(t, b.rdb, lo, hi) != keptA {
		if time.Now().After(deadline) {
			fa := b.n.feeders[0]
			t.Fatalf("B did not catch up: sealed equal %v, kept B %d A %d; streamed %d, pulled %d, pulls sent %d, timeouts %d, dagstore %v, stream %+v",
				meta(b, "sealed_tip") == meta(a, "sealed_tip"), keptInSlots(t, b.rdb, lo, hi), keptA,
				fa.streamed.Load(), fa.pulledIn.Load(), fa.pullsSent.Load(), fa.timeouts.Load(), fa.isDAGStore, b.n.stream)
		}
		time.Sleep(time.Second)
	}
	took := time.Since(t1)
	cancel()
	for range 2 {
		must(t, <-done)
	}
	a.env.Stop()
	b.env.Stop()

	fa := b.n.feeders[0]
	streamed, pulled := fa.streamed.Load(), fa.pulledIn.Load()
	t.Logf("B caught up in %v: %d kept; %d by stream, %d by pull (%d pulls sent, %d timeouts), %d pushes; %.0f transactions a second",
		took.Round(time.Second), keptA, streamed, pulled, fa.pullsSent.Load(), fa.timeouts.Load(), fa.pushes.Load(),
		float64(streamed+pulled)/took.Seconds())

	if ga, gb := canonicalLineage(t, a.rdb, lo, hi), canonicalLineage(t, b.rdb, lo, hi); !slices.Equal(ga, gb) {
		t.Fatalf("canonical lineage in %d..%d: A %d branches, B %d", lo, hi, len(ga), len(gb))
	}
	ca, cb := confirmedPerBranch(t, a.rdb, lo, hi), confirmedPerBranch(t, b.rdb, lo, hi)
	for k, v := range ca {
		if cb[k] != v {
			t.Fatalf("A and B differ in the confirmations of a canonical branch")
		}
	}
	// the stream must have carried the bulk; pulls only fill in
	if streamed < int64(keptA)*9/10 {
		t.Errorf("only %d of %d kept transactions came by stream", streamed, keptA)
	}
}

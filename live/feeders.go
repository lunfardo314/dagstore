package live

import (
	"bytes"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/lunfardo314/proxima/ledger/base"
)

// feeder is one feeder as the loop knows it. The counters are written by peering's goroutines too.
type feeder struct {
	id         peer.ID
	name       string              // its name in peering.peers, for the log
	lrb        *base.TransactionID // its latest LRB answer
	lrbAt      time.Time
	oldest     uint32 // oldest slot its txstore holds, and its purge floor
	floor      uint32
	budget     budget // pulls sent this second
	isDAGStore bool   // it announced itself by heartbeat: a source, paced as one
	sealed     uint32 // a dagstore's sealed slot, from its heartbeat: history streams up to it
	// streamRetryAt passes the feeder over for history streams after one failed with nothing received
	streamRetryAt time.Time

	pushes, pulledIn, pullsSent, timeouts, streamed atomic.Int64
	// silentPulls counts pulls timed out in a row, reset by any pull it answers; at
	// silentPullsMax the feeder is passed over for silentPause, so the ladder does not wait out a
	// timeout per pull on a feeder that has gone away but which peering still counts alive
	silentPulls atomic.Int64
	pausedUntil time.Time
	// holes are slot ranges its txstore lacks, found by the branch-list fetch: pulls skip it there
	// instead of waiting out a timeout per transaction
	holes []slotRange
}

type slotRange struct{ From, To uint32 }

func (f *feeder) inHole(slot uint32) bool {
	for _, h := range f.holes {
		if h.From <= slot && slot <= h.To {
			return true
		}
	}
	return false
}

// addHole records a slot range the feeder lacks, merging it with an adjacent or overlapping one;
// true when it starts a new range.
func (f *feeder) addHole(from, to uint32) bool {
	for i := range f.holes {
		h := &f.holes[i]
		if from <= h.To+1 && h.From <= to+1 {
			h.From, h.To = min(h.From, from), max(h.To, to)
			return false
		}
	}
	f.holes = append(f.holes, slotRange{from, to})
	return true
}

const (
	silentPullsMax = 5
	silentPause    = 30 * time.Second
)

// timedOut records a pull this feeder did not answer.
func (f *feeder) timedOut(now time.Time) {
	f.timeouts.Add(1)
	if now.Before(f.pausedUntil) {
		return // already passed over: pulls sent before the pause time out together
	}
	if f.silentPulls.Add(1) >= silentPullsMax {
		f.silentPulls.Store(0)
		f.pausedUntil = now.Add(silentPause)
		slog.Warn("feeder leaves pulls unanswered: passed over for a while", "name", f.name, "unanswered_in_a_row", silentPullsMax, "pause", silentPause)
	}
}

// lrbPollPeriod is how often each feeder is asked for its LRB: the request and the answer are a
// few bytes, answered from memory, so the tip and the dashboard stay within a slot or two of the
// network. lrbFresh is how old an answer may be and still count: three polls.
const (
	lrbPollPeriod = 10 * time.Second
	lrbFresh      = 3 * lrbPollPeriod
)

// pickLRB returns the LRB the feeders agree on (SPEC.md, tip and branch table): a candidate is
// supported by every feeder whose own LRB has it on its lineage, so feeders a slot or two apart on
// one lineage agree; the newest candidate supported by a majority wins. Without a majority, as when
// the feeders are split between lineages, there is no answer and the tip stays where it is.
// onLineage(a, b) tells whether a is b or one of its predecessors.
func pickLRB(lrbs []base.TransactionID, onLineage func(a, b base.TransactionID) bool) (base.TransactionID, bool) {
	var best base.TransactionID
	found := false
	for _, c := range lrbs {
		support := 0
		for _, f := range lrbs {
			if onLineage(c, f) {
				support++
			}
		}
		if 2*support <= len(lrbs) {
			continue
		}
		if !found || c.Slot() > best.Slot() || (c.Slot() == best.Slot() && bytes.Compare(c[:], best[:]) < 0) {
			best, found = c, true
		}
	}
	return best, found
}

// pullFeeder returns the feeder a pull goes to after tried attempts: the ladder starts at a feeder
// chosen by the transaction's slot, so the pulls of one slot go to one feeder and the next slot's to
// the next (SPEC.md, pull policy), and walks the feeders in turn from there.
func pullFeeder(txid base.TransactionID, tried, feeders int) int {
	return (int(txid.Slot()) + tried) % feeders
}

// branchListFeeder picks, from start in turn, the first alive feeder whose txstore reaches slot; if
// none is known to, the first alive one. -1 if none is alive.
func branchListFeeder(fs []*feeder, start int, slot uint32, alive func(*feeder) bool) int {
	fallback := -1
	for i := range fs {
		k := (start + i) % len(fs)
		if !alive(fs[k]) {
			continue
		}
		if fs[k].lrb != nil && fs[k].oldest <= slot {
			return k
		}
		if fallback < 0 {
			fallback = k
		}
	}
	return fallback
}

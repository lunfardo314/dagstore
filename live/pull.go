package live

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lunfardo314/dagstore/api"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/peering"
)

var cntLinked, cntSigFailed, cntPullsSent, cntBroadPulls, cntLost, cntPurged, cntTipHeld, cntRenumbered atomic.Int64

// sealing counters, since start: branches sealed, and transactions given their confirming branch by
// the canonical walk (part of the canonical history)
var cntSealedBranches, cntConfirmed atomic.Int64

// losing branches counted on the canonical branch of their slot and deleted, since start
var cntLosingBranches atomic.Int64

// pullState is the pull ladder of one missing transaction (SPEC.md section 6.3): the feeders in
// turn, then the other dagstores among the peers, each given PullTimeout, then, for a transaction a
// canonical branch waits for, one broad pull to every peer. A round is the whole ladder,
// MissingRetryInterval apart, and after MissingRetryRounds rounds the transaction is declared lost.
type pullState struct {
	tried    int     // steps of the ladder tried in this round
	to       *feeder // the peer of the pull in flight, nil for a broad pull
	inFlight bool
	sentAt   time.Time
	nextAt   time.Time
	rounds   int
	asked    []string // the peers asked in this round, for the missing record
	// unavailable: a step of this round was skipped because its peer was not alive or paused,
	// which may pass: such a round does not count towards declaring the transaction lost
	unavailable bool
	lineage     bool // a branch of the LRB's lineage: the canonical tip waits for it, so it goes first
}

func (n *Node) wantPull(txid base.TransactionID) {
	if _, ok := n.pulls[txid]; !ok {
		n.pulls[txid] = &pullState{nextAt: time.Now()}
	}
}

// wantPullFirst pulls a branch the canonical tip waits for ahead of everything else.
func (n *Node) wantPullFirst(txid base.TransactionID) {
	n.wantPull(txid)
	n.pulls[txid].lineage = true
}

// ladderStep returns where attempt tried of txid's ladder goes: a feeder, another dagstore, or the broad
// pull (nil, true); false past the end of the ladder.
func (n *Node) ladderStep(txid base.TransactionID, tried int) (*feeder, bool) {
	f, d := len(n.feeders), len(n.others)
	switch {
	case tried < f:
		return n.feeders[pullFeeder(txid, tried, f)], true
	case tried < f+d:
		return n.others[tried-f], true
	case tried == f+d:
		return nil, true
	}
	return nil, false
}

// pullDue sends the pulls due, as far as the budgets allow: PullsPerSecondPerFeeder per node
// feeder and HistoryPullsPerSecond over all of them, SourcePullsPerSecond per dagstore (a source is
// built to serve history, the nodes are not), BroadPullPerSecond for broad pulls. It handles
// timeouts first; then the pulls go out lineage branches first, then oldest first: sealing advances
// in slot order, so the oldest needs are the ones holding it up, and a txid begins with its slot.
// A step that cannot serve the transaction is skipped as tried: a peer not alive or paused, a
// feeder whose txstore does not reach the slot, a broad pull for a transaction no canonical branch
// waits for. A pull whose step has no budget left this second waits for the next call.
func (n *Node) pullDue() error {
	// While the loop is behind on intake, pulls neither go out nor time out: a reply waiting in the
	// intake queue is an answer, not a timeout, and more pulls would only lengthen the queue. Below
	// that the queue still delays replies, by as long as the last one waited, so the timeout counts
	// from when a reply would come out of the queue.
	if len(n.in) > cap(n.in)/2 {
		return nil
	}
	now := time.Now()
	type cand struct {
		txid base.TransactionID
		p    *pullState
		to   *feeder
	}
	var cands []cand
	for txid, p := range n.pulls {
		if p.inFlight {
			timeout := n.params.PullTimeout + n.queueDelay
			if p.to == nil {
				timeout *= 2 // a broad pull waits for the slowest of every peer
			}
			if now.Sub(p.sentAt) < timeout {
				continue
			}
			p.inFlight = false
			if p.to != nil {
				p.to.timedOut(now)
			}
			p.tried++
			p.nextAt = now
		}
		if now.Before(p.nextAt) {
			continue // not due: between rounds, nothing is tried, not even skipped
		}
		var to *feeder
		for {
			fd, ok := n.ladderStep(txid, p.tried)
			if !ok || n.servable(txid, p, fd, now) {
				to = fd
				break
			}
			if fd != nil && !n.pullable(fd, now) {
				p.unavailable = true
			}
			p.tried++
		}
		if _, ok := n.ladderStep(txid, p.tried); !ok {
			p.tried = 0
			if p.unavailable {
				// a source that may hold it could not be asked: the same round again, soon
				p.unavailable = false
				p.nextAt = now.Add(n.params.PullTimeout)
				continue
			}
			p.rounds++
			if err := n.endOfRound(txid, p); err != nil {
				return err
			}
			continue
		}
		cands = append(cands, cand{txid, p, to})
	}
	slices.SortFunc(cands, func(a, b cand) int {
		if a.p.lineage != b.p.lineage {
			if a.p.lineage {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.txid[:], b.txid[:])
	})
	for _, c := range cands {
		if c.to == nil {
			if !n.broad.take(now, n.params.BroadPullPerSecond) {
				continue
			}
			n.gate.AddPulled(c.txid)
			if n.peers.PullTransactionsFromPeers(c.txid) == 0 {
				c.p.tried++
				continue
			}
			cntBroadPulls.Add(1)
			c.p.inFlight, c.p.sentAt, c.p.to = true, now, nil
			c.p.asked = append(c.p.asked, "broad")
			continue
		}
		if c.to.isDAGStore {
			if !c.to.budget.take(now, n.params.SourcePullsPerSecond) {
				continue
			}
		} else {
			if !c.to.budget.has(now, n.params.PullsPerSecondPerFeeder) || !n.history.take(now, n.params.HistoryPullsPerSecond) {
				continue
			}
			c.to.budget.take(now, n.params.PullsPerSecondPerFeeder)
		}
		n.gate.AddPulled(c.txid)
		if n.peers.PullTransactionFromPeer(c.to.id, c.txid) {
			c.p.inFlight, c.p.sentAt, c.p.to = true, now, c.to
			c.p.asked = append(c.p.asked, peering.ShortPeerIDString(c.to.id))
			c.to.pullsSent.Add(1)
			cntPullsSent.Add(1)
		}
	}
	return nil
}

// budget spends pulls at a steady rate: perSecond a second, refilled continuously and held to a
// fifth of a second's worth, so the pulls of a second go out about evenly over it instead of in a
// burst when a new second starts. A burst overflows a feeder's bounded send queue, whose answers
// then drop and look like a feeder not answering.
type budget struct {
	at     time.Time
	tokens float64
}

func (b *budget) refill(now time.Time, perSecond int) {
	if !b.at.IsZero() {
		b.tokens += now.Sub(b.at).Seconds() * float64(perSecond)
	}
	b.at = now
	b.tokens = min(b.tokens, max(1, float64(perSecond)/5))
}

func (b *budget) has(now time.Time, perSecond int) bool {
	b.refill(now, perSecond)
	return b.tokens >= 1
}

// take uses one pull if there is one left.
func (b *budget) take(now time.Time, perSecond int) bool {
	if !b.has(now, perSecond) {
		return false
	}
	b.tokens--
	return true
}

// servable tells whether a step of the ladder can serve the transaction: a peer alive and not
// paused whose txstore, as far as it told, reaches the slot; for the broad pull, a transaction a
// canonical branch waits for, since every peer pays for a broad pull.
func (n *Node) servable(txid base.TransactionID, p *pullState, fd *feeder, now time.Time) bool {
	if fd == nil {
		// a broad pull only once every feeder and dagstore was asked: a round that skipped one
		// down or paused (as when a feeder's answers were dropped by its full send queue) asks it
		// again first
		return !p.unavailable && (p.lineage || n.canonicalWaits(txid))
	}
	slot := txid.Slot()
	return n.pullable(fd, now) && (fd.oldest == 0 || fd.oldest <= slot) && (fd.floor == 0 || fd.floor <= slot) && !fd.inHole(slot)
}

// canonicalWaits tells whether a canonical branch waits for the transaction.
func (n *Node) canonicalWaits(txid base.TransactionID) bool {
	var one int
	err := n.queryRow(`SELECT 1 FROM tx t JOIN waiting w ON w.tx = t.id JOIN branch b ON b.tx = w.branch
		WHERE t.txid = ? AND b.canonical_no IS NOT NULL LIMIT 1`, txid[:]).Scan(&one)
	return err == nil
}

// pullable tells whether pulls may go to the feeder: alive for peering, and not paused for not
// answering.
func (n *Node) pullable(f *feeder, now time.Time) bool {
	return n.alive(f.id) && !now.Before(f.pausedUntil)
}

// endOfRound records a round of the ladder that found nothing, with the peers it asked, and
// declares the transaction lost after the last round. A lost record is kept forever; it no longer
// holds up sealing.
func (n *Node) endOfRound(txid base.TransactionID, p *pullState) error {
	id, _, err := n.lookup(txid)
	if err != nil {
		return err
	}
	tried := fmt.Sprintf("round %d: %s", p.rounds, strings.Join(p.asked, ", "))
	if len(p.asked) == 0 {
		tried = fmt.Sprintf("round %d: no peer could be asked", p.rounds)
	}
	p.asked = nil
	// a pull asked for by the lineage (a branch the canonical tip waits for) has no record yet: every
	// pending or lost transaction gets one, which the lost counts and RetryLost read
	if _, err = n.exec(`INSERT OR IGNORE INTO missing(tx, first_needed) VALUES (?, ?)`, id, time.Now().Unix()); err != nil {
		return err
	}
	if _, err = n.exec(`UPDATE missing SET rounds = ?, tried = ? WHERE tx = ?`, p.rounds, tried, id); err != nil {
		return err
	}
	if p.rounds < n.params.MissingRetryRounds {
		p.nextAt = time.Now().Add(n.params.MissingRetryInterval)
		return nil
	}
	delete(n.pulls, txid)
	cntLost.Add(1)
	slog.Warn("transaction lost", "tx", txid.StringShort(), "rounds", p.rounds)
	_, err = n.exec(`UPDATE tx SET state = ? WHERE id = ?`, store.StateLost, id)
	return err
}

// restore reads back what the loop keeps in memory: the starting slot, the branch list fetch's
// position and the pending pulls.
func (n *Node) restore() error {
	if v, err := n.metaTxID("starting_branch"); err != nil {
		return err
	} else if v != nil {
		n.startSlot = v.Slot()
	}
	if err := n.queryRow(`SELECT coalesce(max(canonical_no), 0), coalesce(max(slot), 0) FROM branch WHERE walked = 1 AND canonical_no IS NOT NULL`).
		Scan(&n.walkedNo, &n.walkedSlot); err != nil {
		return err
	}
	var next int64
	if err := n.queryRow(`SELECT value FROM meta WHERE key = 'branch_list_next'`).Scan(&next); err == nil {
		n.branchFetch.next = uint32(next)
	}
	if err := n.queryRow(`SELECT value FROM meta WHERE key = 'branch_list_checked'`).Scan(&next); err == nil {
		n.branchFetch.checked = uint32(next)
	}
	// branch_list_next is written only by the fetch that runs at start, so after a long run it lags
	// far behind: resume from the trailing check instead. Everything up to it was listed, and the
	// claims committed in the same transaction as branch_list_checked.
	n.branchFetch.next = max(n.branchFetch.next, n.branchFetch.checked)
	if err := n.loadHoles(); err != nil {
		return err
	}
	// before the first step: a history stream started then begins after the sealed slot, not at slot 0
	n.sealedSlot.Store(n.metaSlot("sealed_tip"))
	// CROSS JOIN keeps missing as the outer table; a plain join lets SQLite scan all of tx
	rows, err := n.query(`SELECT t.txid, m.rounds FROM missing m CROSS JOIN tx t ON t.id = m.tx WHERE t.state = ?`, store.StateMissing)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var txid []byte
		var rounds int
		if err = rows.Scan(&txid, &rounds); err != nil {
			return err
		}
		id, err := base.TransactionIDFromBytes(txid)
		if err != nil {
			return err
		}
		n.pulls[id] = &pullState{nextAt: time.Now(), rounds: rounds}
	}
	return rows.Err()
}

// updateInfo refreshes what the API shows of the live state, after each commit.
func (n *Node) updateInfo() {
	info := api.LiveStatus{
		Feeders:           len(n.feeders),
		FeedersAlive:      0,
		PendingPulls:      len(n.pulls),
		Pushed:            cntPushed.Load(),
		PulledIn:          cntPulledIn.Load(),
		Streamed:          cntStreamed.Load(),
		Duplicates:        cntDuplicate.Load(),
		NotFromFeeders:    cntNotFeeder.Load(),
		BadBytes:          cntBadBytes.Load(),
		Stored:            cntStored.Load(),
		Linked:            cntLinked.Load(),
		SigFailed:         cntSigFailed.Load(),
		PullsSent:         cntPullsSent.Load(),
		BroadPulls:        cntBroadPulls.Load(),
		Lost:              cntLost.Load(),
		Purged:            cntPurged.Load(),
		VersionMismatch:   cntVersionMismatch.Load(),
		Unparsed:          cntUnparsed.Load(),
		TipHeld:           cntTipHeld.Load(),
		Renumbered:        cntRenumbered.Load(),
		SealedBranches:    cntSealedBranches.Load(),
		Confirmed:         cntConfirmed.Load(),
		SealedSlotsPerMin: n.rep.sealedRate,
		TipSlotsPerMin:    n.rep.tipRate,
		SealedBrPerMin:    n.rep.sealedBrRate,
		ConfirmedPerMin:   n.rep.confirmedRate,
		Intake:            len(n.in),
	}
	status := func(fd *feeder) api.FeederStatus {
		fs := api.FeederStatus{Peer: fd.id.String(), Name: fd.name, Alive: n.peers.IsAlive(fd.id), OldestSlot: fd.oldest, PurgeFloor: fd.floor,
			Pushes: fd.pushes.Load(), PulledIn: fd.pulledIn.Load(), Streamed: fd.streamed.Load(), PullsSent: fd.pullsSent.Load(), Timeouts: fd.timeouts.Load()}
		for _, h := range fd.holes {
			fs.Holes = append(fs.Holes, [2]uint32{h.From, h.To})
		}
		if fd.lrb != nil {
			fs.LRBSlot = fd.lrb.Slot()
			fs.LRBAge = time.Since(fd.lrbAt).Round(time.Second).String()
		}
		return fs
	}
	for _, fd := range n.feeders {
		fs := status(fd)
		if fs.Alive {
			info.FeedersAlive++
		}
		info.FeederList = append(info.FeederList, fs)
	}
	for _, fd := range n.others {
		info.OtherDAGStores = append(info.OtherDAGStores, status(fd))
	}
	for i, id := range n.replicas {
		info.Replicas = append(info.Replicas, api.FeederStatus{Peer: id.String(), Name: n.replicaNames[i], Alive: n.alive(id)})
	}
	info.ToReplicas = cntToReplicas.Load()
	info.OracleStored, info.OracleMismatch = cntOracleStored.Load(), cntOracleMismatch.Load()
	if n.lrb != nil {
		info.LRB = n.lrb.StringHex()
		info.LRBSlot = n.lrb.Slot()
	}
	f := &n.branchFetch
	info.BranchFetch = api.BranchFetch{Started: f.started, Done: f.done, NextSlot: f.next, TargetSlot: f.target,
		FeederOldestSlot: f.feederOldest, FeederPurgeFloor: f.feederFloor, Entries: f.entriesFetched}
	if n.walkedSlot > 0 {
		walkedSlot := n.walkedSlot
		info.WalkerSlot = &walkedSlot
	}
	n.setLRBReply()
	n.sealedSlot.Store(n.metaSlot("sealed_tip"))
	n.mu.Lock()
	n.info = info
	n.mu.Unlock()
}

// Status is what the API shows of the live state.
func (n *Node) Status() *api.LiveStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	info := n.info
	return &info
}

// RetryLost puts every lost transaction back to pending, with no rounds counted, so that the pull
// ladder asks for it again from the next start. For records declared lost wrongly, as when the loop
// fell so far behind that answers to pulls arrived after their timeouts. A branch already sealed
// with such a gap stays sealed; the transaction is linked when it arrives.
func RetryLost(db *sql.DB) (int64, error) {
	// lost rows declared before every lost transaction got a missing record: one scan of tx, run
	// only when asked
	if _, err := db.Exec(`INSERT OR IGNORE INTO missing(tx, first_needed) SELECT id, ? FROM tx WHERE state = ?`,
		time.Now().Unix(), store.StateLost); err != nil {
		return 0, err
	}
	if _, err := db.Exec(`UPDATE missing SET rounds = 0, tried = NULL WHERE tx IN (SELECT tx FROM missing m CROSS JOIN tx t ON t.id = m.tx WHERE t.state = ?)`,
		store.StateLost); err != nil {
		return 0, err
	}
	res, err := db.Exec(`UPDATE tx SET state = ? WHERE id IN (SELECT m.tx FROM missing m CROSS JOIN tx t ON t.id = m.tx WHERE t.state = ?)`,
		store.StateMissing, store.StateLost)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// retryLostOnNewFeeders puts the lost transactions back to pending when a start finds a feeder the
// store has not had before: a transaction no feeder had may be on the new one. The feeders are kept
// in meta.
func (n *Node) retryLostOnNewFeeders() error {
	var prev []byte
	err := n.db.QueryRow(`SELECT value FROM meta WHERE key = 'feeders'`).Scan(&prev)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	known := make(map[string]bool)
	for _, id := range strings.Fields(string(prev)) {
		known[id] = true
	}
	var cur []string
	added := false
	for _, fd := range n.feeders {
		cur = append(cur, fd.id.String())
		added = added || !known[fd.id.String()]
	}
	if added { // also the first start with this build, which has no list yet
		k, err := RetryLost(n.db)
		if err != nil {
			return err
		}
		slog.Info("a new feeder: lost transactions put back to pending", "count", k)
	}
	slices.Sort(cur)
	_, err = n.db.Exec(`INSERT INTO meta(key, value) VALUES ('feeders', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		strings.Join(cur, " "))
	return err
}

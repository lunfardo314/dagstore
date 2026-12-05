package live

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/peering"
)

// The log tells an operator what the store is doing without the dashboard: a stats line every
// reportPeriod, and one line for each event when it happens (a peer connecting or going away, the
// sync changing phase, the history coming into sync or falling behind).

const (
	reportPeriod = 10 * time.Second
	// inSyncSlots: the sealed tip this close to the canonical tip counts as in sync; sealing trails
	// the walk by the pulls of the newest slots
	inSyncSlots = 10
	// behindSlots: falling this far behind after being in sync is logged
	behindSlots = 60
)

// reporter is the state of the log reports, kept by the loop goroutine.
type reporter struct {
	at                                                    time.Time
	pushed, pulled, linked, stored, sealedBr, confirmedTx int64
	sealed, tip                                           uint32
	sealedRate, tipRate                                   float64 // slots a minute, smoothed
	sealedBrRate, confirmedRate                           float64 // branches and transactions a minute, smoothed
	phase                                                 string
	inSync, walkerAtTip                                   bool
	alive                                                 map[peer.ID]bool
}

// report logs the events since the last report and the stats line.
func (n *Node) report() {
	r := &n.rep
	now := time.Now()
	s := n.Status()
	sealed, tip := n.metaSlot("sealed_tip"), n.metaSlot("canonical_tip")

	n.reportPeers()

	phase := n.phase()
	if phase != r.phase {
		if r.phase != "" {
			slog.Info("sync phase", "from", r.phase, "to", phase)
		}
		r.phase = phase
	}
	if tip > 0 && n.walkedSlot > 0 {
		// logged again only after falling well behind, not as the tip moves on
		if n.walkedSlot+inSyncSlots >= tip && !r.walkerAtTip {
			slog.Info("history walker reached the canonical tip", "slot", n.walkedSlot)
			r.walkerAtTip = true
		} else if n.walkedSlot+behindSlots < tip {
			r.walkerAtTip = false
		}
	}
	if tip > 0 && sealed > 0 {
		if sealed+inSyncSlots >= tip && !r.inSync {
			slog.Info("IN SYNC: history sealed up to the canonical tip", "sealed_slot", sealed, "canonical_tip", tip)
			r.inSync = true
		} else if r.inSync && sealed+behindSlots < tip {
			slog.Warn("fell behind: sealing trails the canonical tip", "sealed_slot", sealed, "canonical_tip", tip, "behind_slots", tip-sealed)
			r.inSync = false
		}
	}

	// rates over the interval; the sealing and tip speeds smoothed over a few minutes, since sealing
	// moves in bursts
	dt := now.Sub(r.at).Seconds()
	perSec := func(cur, prev int64) string {
		if r.at.IsZero() || dt <= 0 || cur < prev {
			return "-"
		}
		return fmt.Sprintf("%.1f", float64(cur-prev)/dt)
	}
	perMin := func(cur, prev int64) string {
		if r.at.IsZero() || dt <= 0 || cur < prev {
			return "-"
		}
		return fmt.Sprintf("%.0f", float64(cur-prev)/dt*60)
	}
	smooth := func(rate *float64, cur, prev int64) {
		if r.at.IsZero() || dt <= 0 || cur < prev || prev == 0 {
			return
		}
		inst := float64(cur-prev) / dt * 60
		if *rate == 0 {
			*rate = inst
		} else {
			*rate = 0.95**rate + 0.05*inst
		}
	}
	smooth(&r.sealedRate, int64(sealed), int64(r.sealed))
	smooth(&r.tipRate, int64(tip), int64(r.tip))
	smooth(&r.sealedBrRate, s.SealedBranches, r.sealedBr)
	smooth(&r.confirmedRate, s.Confirmed, r.confirmedTx)
	attrs := []any{"phase", phase}
	if tip > 0 {
		attrs = append(attrs, "sealed", sealed, "walker", n.walkedSlot, "canonical_tip", tip)
		if n.startSlot > 0 && tip > n.startSlot {
			attrs = append(attrs, "sealed_pct", fmt.Sprintf("%.2f", 100*float64(sealed-min(sealed, n.startSlot))/float64(tip-n.startSlot)))
		}
		if sealed > 0 {
			attrs = append(attrs, "behind_slots", tip-min(tip, sealed))
			if sealed+inSyncSlots < tip {
				attrs = append(attrs, "eta", eta(tip-sealed, r.sealedRate-r.tipRate))
			}
		}
		attrs = append(attrs, "sealed_slots_min", fmt.Sprintf("%.1f", r.sealedRate),
			"sealed_branches_min", perMin(s.SealedBranches, r.sealedBr), "confirmed_tx_min", perMin(s.Confirmed, r.confirmedTx))
	} else if f := &n.branchFetch; f.started && !f.done {
		attrs = append(attrs, "branch_list_slot", f.next, "branch_list_to", f.target)
	}
	attrs = append(attrs, "lrb", s.LRBSlot, "now", ledger.TimeNow().Slot,
		"push_s", perSec(s.Pushed, r.pushed), "pull_s", perSec(s.PulledIn, r.pulled), "linked_s", perSec(s.Linked, r.linked),
		"pending_pulls", s.PendingPulls, "intake", s.Intake, "lost", s.Lost,
		"feeders", fmt.Sprintf("%d/%d", s.FeedersAlive, s.Feeders))
	slog.Info("stats", attrs...)

	r.at, r.pushed, r.pulled, r.linked, r.stored = now, s.Pushed, s.PulledIn, s.Linked, s.Stored
	r.sealedBr, r.confirmedTx = s.SealedBranches, s.Confirmed
	r.sealed, r.tip = sealed, tip
}

// reportPeers logs each feeder, replica and other dagstore connecting or going away.
func (n *Node) reportPeers() {
	r := &n.rep
	if r.alive == nil {
		r.alive = make(map[peer.ID]bool)
	}
	check := func(role, name string, id peer.ID) {
		alive := n.alive(id)
		was, known := r.alive[id]
		r.alive[id] = alive
		switch {
		case alive && !was:
			slog.Info(role+" connected", "name", name, "peer", peering.ShortPeerIDString(id))
		case !alive && was:
			slog.Warn(role+" disconnected", "name", name, "peer", peering.ShortPeerIDString(id))
		case !alive && !known:
			slog.Warn(role+" not connected", "name", name, "peer", peering.ShortPeerIDString(id))
		}
	}
	for _, fd := range n.feeders {
		check("feeder", fd.name, fd.id)
	}
	for i, id := range n.replicas {
		check("replica", n.replicaNames[i], id)
	}
	for _, fd := range n.others {
		check("other dagstore", "", fd.id)
	}
}

// phase names what the sync is doing.
func (n *Node) phase() string {
	f := &n.branchFetch
	switch {
	case !f.started:
		return "waiting for feeders"
	case !f.done && n.startSlot == 0:
		return "fetching branch list"
	case n.startSlot == 0:
		return "choosing starting branch"
	case n.rep.inSync:
		return "in sync"
	default:
		return "syncing"
	}
}

func (n *Node) metaSlot(key string) uint32 {
	if v, _ := n.metaTxID(key); v != nil {
		return v.Slot()
	}
	return 0
}

func eta(remaining uint32, closingPerMin float64) string {
	if closingPerMin <= 0.01 {
		return "not catching up"
	}
	d := time.Duration(float64(remaining) / closingPerMin * float64(time.Minute))
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%.1fd", d.Hours()/24)
	case d >= time.Hour:
		return fmt.Sprintf("%.1fh", d.Hours())
	default:
		return d.Round(time.Minute).String()
	}
}

package live

import (
	"bytes"
	"database/sql"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/ledger/oracle"
	"github.com/lunfardo314/proxima/ledger/transaction"
)

// A feeder pushes a branch's oracle data (Proxima's kb/oracle_data.md) after attaching the branch,
// so it may arrive before the branch's bytes. It is stored once it matches the commitment in the
// branch's stem, and passed on to the dagstores this one feeds.

type oracleMsg struct {
	from   peer.ID
	branch base.TransactionID
	data   []byte
	at     time.Time
}

const (
	oracleWaitMax = 1000             // pairs held for branches not stored yet; more are dropped
	oracleWaitTTL = 10 * time.Minute // a branch that has not arrived by then gets no oracle data by push
)

var cntOracleStored, cntOracleMismatch atomic.Int64

func (n *Node) onOracleData(m oracleMsg) error {
	done, err := n.storeOracleData(m)
	if err == nil && !done && len(n.oracleWaiting) < oracleWaitMax {
		n.oracleWaiting[m.branch] = m
	}
	return err
}

// retryOracleData tries again the pairs whose branch had not been stored, once a step.
func (n *Node) retryOracleData() error {
	for b, m := range n.oracleWaiting {
		done, err := n.storeOracleData(m)
		if err != nil {
			return err
		}
		if done || time.Since(m.at) > oracleWaitTTL {
			delete(n.oracleWaiting, b)
		}
	}
	return nil
}

// storeOracleData checks the pair against the branch's commitment and stores it. It returns false
// while the branch is not stored or not readable yet, true once the pair is settled either way.
func (n *Node) storeOracleData(m oracleMsg) (bool, error) {
	var id int64
	var data []byte
	var dict sql.NullInt64
	err := n.queryRow(`SELECT t.id, b.bytes, b.dict FROM tx t JOIN tx_bytes b ON b.id = t.id WHERE t.txid = ?`, m.branch[:]).
		Scan(&id, &data, &dict)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var stored int
	if err = n.queryRow(`SELECT count(*) FROM branch_oracle WHERE branch = ?`, id).Scan(&stored); err != nil || stored > 0 {
		return true, err
	}
	raw, err := n.codec.Decode(dict, data)
	if err != nil {
		return false, err
	}
	tx, err := transaction.Parse(raw)
	if err != nil {
		return false, nil // stored unparsed, under a library this build does not know: wait for the upgrade
	}
	if facts, _ := store.BranchFactsOf(tx); !oracleMatches(facts.DAGDelta, m.data) {
		cntOracleMismatch.Add(1)
		slog.Warn("oracle data does not match the branch's commitment: dropped", "branch", m.branch.StringShort(), "from", n.peerName(m.from))
		return true, nil
	}
	if _, err = n.exec(`INSERT INTO branch_oracle(branch, bytes) VALUES (?, ?)`, id, m.data); err != nil {
		return true, err
	}
	cntOracleStored.Add(1)
	if n.feedsDAGStores {
		n.peers.PushOracleDataToDAGStores(m.branch, m.data)
	}
	return true, nil
}

// oracleMatches tells whether data is the oracle data the stem's derived values commit to. A branch
// with no commitment (uncommitted) or committing to no oracle data matches no data.
func oracleMatches(d *ledger.DAGDeltaData, data []byte) bool {
	return d != nil && d.HasOracleCommitment && len(d.OracleCommitment) > 0 && bytes.Equal(oracle.Commitment(data), d.OracleCommitment)
}

// answerPullOracleData answers another dagstore's pull from the table; nothing when it has none.
func (n *Node) answerPullOracleData(from peer.ID, branch base.TransactionID) {
	var data []byte
	if n.readDB().QueryRow(`SELECT o.bytes FROM branch_oracle o JOIN tx t ON t.id = o.branch WHERE t.txid = ?`, branch[:]).Scan(&data) == nil {
		n.peers.SendOracleData(from, branch, data)
	}
}

// peerName is a feeder's name from the config, else the peer ID's tail.
func (n *Node) peerName(id peer.ID) string {
	if fd := n.feederByID[id]; fd != nil {
		return fd.name
	}
	s := id.String()
	return ".." + s[max(0, len(s)-8):]
}

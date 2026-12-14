package live

import (
	"testing"
	"time"

	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/ledger/oracle"
)

// Oracle data is accepted only when the branch's stem commits to exactly those bytes: a branch with
// no commitment (element 5 absent) or committing to no oracle data accepts nothing.
func TestOracleMatches(t *testing.T) {
	data := []byte{1, 0xAA, 0xBB}
	committed := &ledger.DAGDeltaData{OracleCommitment: oracle.Commitment(data), HasOracleCommitment: true}
	cases := []struct {
		name string
		d    *ledger.DAGDeltaData
		data []byte
		want bool
	}{
		{"matching", committed, data, true},
		{"other bytes", committed, []byte{1, 0xAA}, false},
		{"uncommitted", &ledger.DAGDeltaData{}, data, false},
		{"committed to none", &ledger.DAGDeltaData{HasOracleCommitment: true}, data, false},
		{"no derived values", nil, data, false},
	}
	for _, c := range cases {
		if got := oracleMatches(c.d, c.data); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// Oracle data pushed before its branch is stored waits, is retried every step, and is dropped once
// it has waited oracleWaitTTL; data for a branch the store has never seen is never stored.
func TestOracleDataWaitsForBranch(t *testing.T) {
	f := newForkNode(t, "oracle")
	n := f.n
	var branch base.TransactionID
	copy(branch[:], forkTxID("A10")) // a branch row with no bytes: the pair must wait
	must(t, n.onOracleData(oracleMsg{branch: branch, data: []byte{1}, at: time.Now()}))
	if len(n.oracleWaiting) != 1 {
		t.Fatalf("%d pairs waiting, want 1", len(n.oracleWaiting))
	}
	must(t, n.retryOracleData())
	if len(n.oracleWaiting) != 1 {
		t.Fatalf("pair dropped before its time")
	}
	n.oracleWaiting[branch] = oracleMsg{branch: branch, data: []byte{1}, at: time.Now().Add(-oracleWaitTTL - time.Second)}
	must(t, n.retryOracleData())
	if len(n.oracleWaiting) != 0 {
		t.Errorf("pair still waiting after oracleWaitTTL")
	}
	var c int
	must(t, n.queryRow(`SELECT count(*) FROM branch_oracle`).Scan(&c))
	if c != 0 {
		t.Errorf("%d oracle rows stored without the branch's bytes", c)
	}
}

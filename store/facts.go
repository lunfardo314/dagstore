package store

import (
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/ledger/transaction"
)

// TxKind is the tx.kind of a transaction.
func TxKind(tx *transaction.Transaction) int {
	switch {
	case tx.IsBranchTransaction():
		return KindBranch
	case tx.IsSequencerTransaction():
		return KindSequencer
	case tx.IsMiningTransaction():
		return KindMining
	}
	return KindPlain
}

// SequencerID is the chain ID of a sequencer transaction's sequencer output.
func SequencerID(tx *transaction.Transaction) (ret base.ChainID, ok bool) {
	if !tx.IsSequencerTransaction() {
		return
	}
	tx.ForEachProducedOutput(func(_ byte, o *ledger.Output, oid base.OutputID) bool {
		if !o.IsSequencerOutput() {
			return true
		}
		if cc := o.ChainConstraint(); cc != nil {
			ret, ok = cc.ChainID, true
			if cc.IsOrigin() {
				ret = base.MakeOriginChainID(oid)
			}
		}
		return false
	})
	return
}

// Stem is the stem lock of a branch transaction, nil for any other.
func Stem(tx *transaction.Transaction) (stem *ledger.StemLock) {
	if !tx.IsBranchTransaction() {
		return nil
	}
	tx.ForEachProducedOutput(func(_ byte, o *ledger.Output, _ base.OutputID) bool {
		if s, ok := o.StemLock(); ok {
			stem = s
			return false
		}
		return true
	})
	return
}

// BranchColumns are the branch row's columns of the values a branch transaction carries, in the
// order of BranchFacts.Args.
const BranchColumns = `total_coverage, total_supply, slot_inflation, frozen_coverage, num_confirmed, num_seq_tx, num_seq, coverage_delta`

// BranchFacts are the values a branch transaction carries for its slot: the stem's totals and
// derived values, and the coverage delta of its sequencer output. A value the branch does not carry
// is nil, stored as NULL.
type BranchFacts struct {
	Stem          *ledger.StemLock
	DAGDelta      *ledger.DAGDeltaData
	CoverageDelta *uint64
}

// BranchFactsOf reads a branch transaction's values, false if it has no stem.
func BranchFactsOf(tx *transaction.Transaction) (ret BranchFacts, ok bool) {
	if !tx.IsBranchTransaction() {
		return
	}
	tx.ForEachProducedOutput(func(_ byte, o *ledger.Output, _ base.OutputID) bool {
		if s, isStem := o.StemLock(); isStem {
			ret.Stem = s
			if d, has := o.DAGDeltaData(); has {
				ret.DAGDelta = d
			}
		} else if o.IsSequencerOutput() {
			if sc, _ := o.SequencerConstraint(); sc != nil {
				ret.CoverageDelta = &sc.CoverageDelta
			}
		}
		return true
	})
	return ret, ret.Stem != nil
}

// Args are the values of BranchColumns, stored as SQLite's signed integers.
func (f BranchFacts) Args() []any {
	ret := []any{int64(f.Stem.TotalCoverage), int64(f.Stem.TotalSupply), int64(f.Stem.SlotInflation), nil, nil, nil, nil, nil}
	if d := f.DAGDelta; d != nil {
		ret[3], ret[4], ret[5], ret[6] = int64(d.FrozenCoverage), int64(d.NumConfirmedTransactions), int64(d.NumSeqTransactions), int64(d.NumSeq)
	}
	if f.CoverageDelta != nil {
		ret[7] = int64(*f.CoverageDelta)
	}
	return ret
}

// OutputFacts are the indexed columns of an output row.
type OutputFacts struct {
	Lock      string // "" if the lock is not recognised
	Account   []byte // the first non-empty index value, nil if none
	ChainID   *base.ChainID
	ChainKind int
	Chain     *ChainFacts // a chain output's values, for its chain_output row
}

func OutputFactsOf(o *ledger.Output, oid base.OutputID) (ret OutputFacts) {
	if lock, err := ledger.LockFromOutputElements(o.MustAt(int(ledger.ConstraintIndexIndexValues)), o.MustAt(int(ledger.ConstraintIndexLock))); err == nil {
		ret.Lock = lock.Name()
	}
	for _, v := range o.IndexValues() {
		if len(v) > 0 {
			ret.Account = v
			break
		}
	}
	if cf, ok := ChainFactsOf(o, oid); ok {
		ret.ChainID, ret.ChainKind, ret.Chain = &cf.ChainID, cf.Kind, &cf
	}
	return
}

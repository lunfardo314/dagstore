package store

import (
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
)

// Chain output kinds (chain_output.kind, chain.kind), as the node's chain explorer classifies them:
// the sequencer and foundry constraints share output element 4 and exclude each other, then a
// delegate lock, then the mine chain.
const (
	ChainOther      = 0
	ChainSequencer  = 1
	ChainDelegation = 2
	ChainMine       = 3
	ChainFoundry    = 4
)

// ChainFacts are the values a chain output carries, as the chain_output row stores them: what the
// history of a chain is analysed from. Values of another kind stay zero, or nil.
type ChainFacts struct {
	ChainID      base.ChainID
	Kind         int
	Balance      uint64
	Frozen       int64  // frozen coverage, first slot of the amounts
	Height       uint64 // the chain's transition counter
	BranchHeight uint32 // branches the chain produced
	OriginSlot   uint32
	Inflation    uint64 // cumulative chain inflation
	BranchBonus  uint64 // cumulative branch inflation bonus
	Seq          *SeqFacts
	Dlg          *DlgFacts
}

// SeqFacts are a sequencer output's own data.
type SeqFacts struct {
	Name          string
	MinFee        uint64
	AskedBonus    uint64
	MarginPromill uint16
}

// DlgFacts are a delegation output's lock and state.
type DlgFacts struct {
	Target          base.ChainID
	Master          []byte
	Cut             uint16 // promille of the inflation the target keeps
	State           byte   // undefined, frozen, on hold
	LastFrozenEpoch uint32
}

// ChainFactsOf parses a chain output, false if it is no chain output. It reads the library of the
// output's slot, as validation would.
func ChainFactsOf(o *ledger.Output, oid base.OutputID) (ret ChainFacts, ok bool) {
	cc := o.ChainConstraint()
	if cc == nil {
		return
	}
	ret.ChainID = cc.ChainID
	if cc.IsOrigin() {
		ret.ChainID = base.MakeOriginChainID(oid)
	}
	ret.Balance = o.TokenBalance()
	ret.Frozen = o.FrozenCoverage(0)
	ret.Height, ret.BranchHeight, ret.OriginSlot = cc.TransitionCounter, cc.BranchCounter, cc.OriginSlot
	ret.Inflation, ret.BranchBonus = cc.CumulativeChainInflation, cc.CumulativeBranchBonus

	lib := ledger.L(oid.Slot())
	switch {
	case ret.ChainID == base.MineChainID:
		ret.Kind = ChainMine
	case o.IsSequencerOutput():
		ret.Kind = ChainSequencer
		if sd, err := ledger.ParseSequencerData(o); err == nil {
			ret.Seq = &SeqFacts{Name: sd.Name(), MinFee: sd.MinimumFee(), AskedBonus: sd.BranchBonus(), MarginPromill: sd.InflationProfitMarginPromille()}
		}
	case isFoundry(o, lib):
		ret.Kind = ChainFoundry
	case o.DelegationLock() != nil:
		ret.Kind = ChainDelegation
		dl := o.DelegationLock()
		ret.Dlg = &DlgFacts{Target: dl.Target, Master: dl.MasterID[:], Cut: dl.RequiredInflationCut}
		// the state is the last element of a delegation output
		if n := o.NumElements(); n > 0 {
			if data, err := o.ConstraintAt(byte(n - 1)); err == nil {
				if st, err := ledger.DelegateLockStateFromBytesWithLib(data, lib); err == nil {
					ret.Dlg.State, ret.Dlg.LastFrozenEpoch = st.State, st.LastFrozenEpoch
				}
			}
		}
	default:
		ret.Kind = ChainOther
	}
	return ret, true
}

func isFoundry(o *ledger.Output, lib *ledger.Library) bool {
	data, err := o.At(int(ledger.SequencerConstraintFixedIndex))
	if err != nil || len(data) == 0 {
		return false
	}
	_, err = ledger.FoundryFromBytesWithLib(data, lib)
	return err == nil
}

// ChainOutputInsert writes a chain_output row; its arguments are ChainOutputArgs.
const ChainOutputInsert = `INSERT OR IGNORE INTO chain_output(chain, slot, tx, idx, kind, tx_kind, balance, frozen, height,
	branch_height, origin_slot, inflation, branch_bonus, seq_name, seq_min_fee, seq_asked_bonus, seq_margin,
	dlg_target, dlg_master, dlg_cut, dlg_state, dlg_frozen_epoch) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

// ChainOutputArgs are the arguments of ChainOutputInsert. target is the chain row of a delegation's
// target, master the account row of its master, both nil for any other kind.
func ChainOutputArgs(chainRow int64, oid base.OutputID, txRow int64, txKind int, f ChainFacts, target, master any) []any {
	var seqName, seqMinFee, seqBonus, seqMargin, dlgCut, dlgState, dlgEpoch any
	if f.Seq != nil {
		seqName, seqMinFee, seqBonus, seqMargin = f.Seq.Name, int64(f.Seq.MinFee), int64(f.Seq.AskedBonus), int64(f.Seq.MarginPromill)
	}
	if f.Dlg != nil {
		dlgCut, dlgState, dlgEpoch = int64(f.Dlg.Cut), int64(f.Dlg.State), int64(f.Dlg.LastFrozenEpoch)
	}
	// stored as SQLite's signed integers, read back as the uint64 they were
	return []any{chainRow, oid.Slot(), txRow, oid.Index(), f.Kind, txKind, int64(f.Balance), f.Frozen, int64(f.Height),
		int64(f.BranchHeight), int64(f.OriginSlot), int64(f.Inflation), int64(f.BranchBonus), seqName, seqMinFee, seqBonus, seqMargin,
		target, master, dlgCut, dlgState, dlgEpoch}
}

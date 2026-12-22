package api

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/base"
)

// The history of chains, from chain_output: one row per chain output with what it carries, so that
// a chain's performance over time is read without parsing transactions. Every query takes a slot
// range, from_slot to to_slot, both optional: to_slot defaults to the newest output concerned and
// from_slot to defaultChainSlots before it. A chain normally has one output a slot.
const defaultChainSlots = 1000

// chainOutput is a chain output as the chain queries show it.
type chainOutput struct {
	chainRow, txRow int64
	idx             int
	Chain           string     `json:"chain"`
	OutputID        string     `json:"output_id"`
	TxID            string     `json:"txid"`
	Slot            uint32     `json:"slot"`
	Kind            string     `json:"kind"`
	TxKind          string     `json:"tx_kind"`
	Balance         uint64     `json:"balance"`
	Frozen          int64      `json:"frozen_coverage"`
	Height          uint64     `json:"height"`
	BranchHeight    uint32     `json:"branch_height"`
	OriginSlot      uint32     `json:"origin_slot"`
	Inflation       uint64     `json:"cumulative_inflation"`
	BranchBonus     uint64     `json:"cumulative_branch_bonus"`
	Sequencer       *seqOutput `json:"sequencer,omitempty"`
	Delegation      *dlgOutput `json:"delegation,omitempty"`
	ConsumedBy      []txRef    `json:"consumed_by"`
}

type seqOutput struct {
	Name           string `json:"name"`
	MinFee         uint64 `json:"min_fee"`
	AskedBonus     uint64 `json:"asked_branch_bonus"`
	MarginPromille uint16 `json:"profit_margin_promille"`
}

type dlgOutput struct {
	Target          string `json:"target"`
	Master          string `json:"master"`
	CutPromille     uint16 `json:"inflation_cut_promille"`
	State           string `json:"state"`
	LastFrozenEpoch uint32 `json:"last_frozen_epoch"`
}

var delegationStates = []string{"not frozen", "frozen", "on hold"}

const chainOutputSelect = `SELECT co.chain, co.tx, c.chain_id, t.txid, co.slot, co.idx, co.kind, co.tx_kind, co.balance, co.frozen,
	co.height, co.branch_height, co.origin_slot, co.inflation, co.branch_bonus, co.seq_name, co.seq_min_fee, co.seq_asked_bonus, co.seq_margin,
	tc.chain_id, ma.holder, co.dlg_cut, co.dlg_state, co.dlg_frozen_epoch
	FROM chain_output co
	JOIN chain c ON c.id = co.chain
	JOIN tx t ON t.id = co.tx
	LEFT JOIN chain tc ON tc.id = co.dlg_target
	LEFT JOIN account ma ON ma.id = co.dlg_master `

// chainOutputs reads chain outputs and what consumed each.
func (s *Server) chainOutputs(ctx context.Context, where string, args ...any) ([]*chainOutput, error) {
	rows, err := s.db.QueryContext(ctx, chainOutputSelect+where, args...)
	if err != nil {
		return nil, err
	}
	ret := make([]*chainOutput, 0)
	for rows.Next() {
		var (
			r                                 chainOutput
			chainID, txid, target, master     []byte
			kind                              int
			txKind                            sql.NullInt64
			balance, height, inflation, bonus int64
			seqName                           sql.NullString
			seqFee, seqBonus, seqMargin       sql.NullInt64
			dlgCut, dlgState, dlgEpoch        sql.NullInt64
		)
		if err = rows.Scan(&r.chainRow, &r.txRow, &chainID, &txid, &r.Slot, &r.idx, &kind, &txKind, &balance, &r.Frozen,
			&height, &r.BranchHeight, &r.OriginSlot, &inflation, &bonus, &seqName, &seqFee, &seqBonus, &seqMargin,
			&target, &master, &dlgCut, &dlgState, &dlgEpoch); err != nil {
			rows.Close()
			return nil, err
		}
		r.Chain = hex.EncodeToString(chainID)
		r.TxID = hex.EncodeToString(txid)
		r.OutputID = r.TxID + fmt.Sprintf("%02x", r.idx)
		r.Kind = store.Name(store.ChainKindNames, sql.NullInt64{Int64: int64(kind), Valid: true})
		r.TxKind = store.Name(store.KindNames, txKind)
		// stored as SQLite's signed integers, read back as the uint64 they were
		r.Balance, r.Height, r.Inflation, r.BranchBonus = uint64(balance), uint64(height), uint64(inflation), uint64(bonus)
		if seqName.Valid {
			r.Sequencer = &seqOutput{Name: seqName.String, MinFee: uint64(seqFee.Int64), AskedBonus: uint64(seqBonus.Int64), MarginPromille: uint16(seqMargin.Int64)}
		}
		if dlgCut.Valid {
			r.Delegation = &dlgOutput{Target: hex.EncodeToString(target), Master: hex.EncodeToString(master), CutPromille: uint16(dlgCut.Int64),
				State: store.Name(delegationStates, dlgState), LastFrozenEpoch: uint32(dlgEpoch.Int64)}
		}
		ret = append(ret, &r)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, r := range ret {
		if r.ConsumedBy, err = s.txRefs(ctx, `SELECT `+refColumns+` FROM input i JOIN tx t ON t.id = i.tx WHERE i.producer = ? AND i.out_idx = ?`, r.txRow, r.idx); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// slotRange reads from_slot and to_slot, the latter defaulting to newest and the former to
// defaultChainSlots before the latter.
func slotRange(r *http.Request, newest uint32) (from, to uint32, err error) {
	q := r.URL.Query()
	to = newest
	if v := q.Get("to_slot"); v != "" {
		if to, err = parseSlot(v); err != nil {
			return
		}
	}
	from = to - min(to, defaultChainSlots-1)
	if v := q.Get("from_slot"); v != "" {
		if from, err = parseSlot(v); err != nil {
			return
		}
	}
	if to < from {
		err = badRequest("to_slot is below from_slot")
	}
	return
}

// chainCursor is the position of a chain output in time order, for paging: within a slot, a chain's
// outputs are in the order of their height.
type chainCursor struct {
	slot, chain, height, tx, idx int64
}

func parseChainCursor(v string) (c chainCursor, err error) {
	if v == "" {
		return chainCursor{slot: -1}, nil
	}
	p := strings.Split(v, ".")
	if len(p) != 5 {
		return c, badRequest("bad cursor")
	}
	var n [5]int64
	for i := range p {
		if n[i], err = strconv.ParseInt(p[i], 10, 64); err != nil {
			return c, badRequest("bad cursor")
		}
	}
	return chainCursor{n[0], n[1], n[2], n[3], n[4]}, nil
}

func (r *chainOutput) cursor() string {
	return fmt.Sprintf("%d.%d.%d.%d.%d", r.Slot, r.chainRow, r.Height, r.txRow, r.idx)
}

type chainOutputPage struct {
	Chain    string         `json:"chain,omitempty"`
	Kind     string         `json:"kind,omitempty"`
	FromSlot uint32         `json:"from_slot"`
	ToSlot   uint32         `json:"to_slot"`
	Items    []*chainOutput `json:"items"`
	Next     string         `json:"next,omitempty"`
}

// chain lists the outputs of one chain over a slot range, in the chain's time order.
func (s *Server) chain(w http.ResponseWriter, r *http.Request) error {
	b, err := decodeHex(r.PathValue("chainID"))
	if err != nil {
		return badRequest("bad chain ID: hex expected")
	}
	chainID, err := base.ChainIDFromBytes(b)
	if err != nil {
		return badRequest("bad chain ID: %v", err)
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	var id int64
	if err = s.db.QueryRowContext(ctx, `SELECT id FROM chain WHERE chain_id = ?`, chainID[:]).Scan(&id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return notFound("chain %s is not in the store", chainID.StringShort())
		}
		return err
	}
	var last sql.NullInt64
	if err = s.db.QueryRowContext(ctx, `SELECT max(slot) FROM chain_output WHERE chain = ?`, id).Scan(&last); err != nil {
		return err
	}
	from, to, err := slotRange(r, uint32(last.Int64))
	if err != nil {
		return err
	}
	limit, err := s.limit(r, s.cfg.MaxLimit)
	if err != nil {
		return err
	}
	c, err := parseChainCursor(r.URL.Query().Get("after"))
	if err != nil {
		return err
	}
	items, err := s.chainOutputs(ctx, `WHERE co.chain = ? AND co.slot BETWEEN ? AND ? AND (co.slot, co.height, co.tx, co.idx) > (?, ?, ?, ?)
		ORDER BY co.slot, co.height, co.tx, co.idx LIMIT ?`, id, from, to, c.slot, c.height, c.tx, c.idx, limit)
	if err != nil {
		return err
	}
	ret := &chainOutputPage{Chain: chainID.StringHex(), FromSlot: from, ToSlot: to, Items: items}
	if len(items) == limit {
		ret.Next = items[len(items)-1].cursor()
	}
	return writeJSON(w, ret)
}

// chainOutputsInRange lists the outputs of every chain over a slot range, in time order, optionally
// of one kind.
func (s *Server) chainOutputsInRange(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := s.ctx(r)
	defer cancel()
	var newest sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT max(slot) FROM chain_output`).Scan(&newest); err != nil {
		return err
	}
	from, to, err := slotRange(r, uint32(newest.Int64))
	if err != nil {
		return err
	}
	limit, err := s.limit(r, s.cfg.MaxLimit)
	if err != nil {
		return err
	}
	c, err := parseChainCursor(r.URL.Query().Get("after"))
	if err != nil {
		return err
	}
	where := `WHERE co.slot BETWEEN ? AND ? AND (co.slot, co.chain, co.height, co.tx, co.idx) > (?, ?, ?, ?, ?)`
	args := []any{from, to, c.slot, c.chain, c.height, c.tx, c.idx}
	kind := r.URL.Query().Get("kind")
	if kind != "" {
		k := store.Code(store.ChainKindNames, kind)
		if k < 0 {
			return badRequest("kind is one of %v", store.ChainKindNames)
		}
		where += ` AND co.kind = ?`
		args = append(args, k)
	}
	items, err := s.chainOutputs(ctx, where+` ORDER BY co.slot, co.chain, co.height, co.tx, co.idx LIMIT ?`, append(args, limit)...)
	if err != nil {
		return err
	}
	ret := &chainOutputPage{Kind: kind, FromSlot: from, ToSlot: to, Items: items}
	if len(items) == limit {
		ret.Next = items[len(items)-1].cursor()
	}
	return writeJSON(w, ret)
}

// chainSummary is a chain as /chains lists it: its kind, first and last slot in the canonical
// history, and its newest output.
type chainSummary struct {
	Chain     string       `json:"chain"`
	Kind      string       `json:"kind"`
	FirstSlot uint32       `json:"first_slot"`
	LastSlot  uint32       `json:"last_slot"`
	Newest    *chainOutput `json:"newest"`
}

// chainsScanned bounds the chains one /chains page reads past its filters, as a multiple of its limit.
const chainsScanned = 20

// chains lists the chains of the canonical history in the order they were first seen, optionally
// of one kind (that of their newest output) or active since a slot. First and last slots come from
// chain_output's key, one lookup each.
func (s *Server) chains(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := s.ctx(r)
	defer cancel()
	q := r.URL.Query()
	limit, err := s.limit(r, s.cfg.MaxLimit)
	if err != nil {
		return err
	}
	var after int64
	if v := q.Get("after"); v != "" {
		if after, err = strconv.ParseInt(v, 10, 64); err != nil {
			return badRequest("bad cursor")
		}
	}
	kind := q.Get("kind")
	if kind != "" && store.Code(store.ChainKindNames, kind) < 0 {
		return badRequest("kind is one of %v", store.ChainKindNames)
	}
	var activeFrom uint32
	if v := q.Get("active_from_slot"); v != "" {
		if activeFrom, err = parseSlot(v); err != nil {
			return err
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, chain_id FROM chain WHERE id > ? ORDER BY id LIMIT ?`, after, limit*chainsScanned)
	if err != nil {
		return err
	}
	type cand struct {
		id      int64
		chainID []byte
	}
	var cands []cand
	for rows.Next() {
		var c cand
		if err = rows.Scan(&c.id, &c.chainID); err != nil {
			rows.Close()
			return err
		}
		cands = append(cands, c)
	}
	rows.Close()
	ret := struct {
		Items []*chainSummary `json:"items"`
		Next  string          `json:"next,omitempty"`
	}{Items: make([]*chainSummary, 0)}
	var lastID int64
	for _, c := range cands {
		lastID = c.id
		newest, err := s.chainOutputs(ctx, `WHERE co.chain = ? ORDER BY co.slot DESC, co.height DESC, co.tx DESC, co.idx DESC LIMIT 1`, c.id)
		if err != nil {
			return err
		}
		if len(newest) == 0 || (kind != "" && newest[0].Kind != kind) || newest[0].Slot < activeFrom {
			continue // no output in the canonical history, or filtered out
		}
		cs := &chainSummary{Chain: hex.EncodeToString(c.chainID), Kind: newest[0].Kind, LastSlot: newest[0].Slot, Newest: newest[0]}
		if err = s.db.QueryRowContext(ctx, `SELECT min(slot) FROM chain_output WHERE chain = ?`, c.id).Scan(&cs.FirstSlot); err != nil {
			return err
		}
		ret.Items = append(ret.Items, cs)
		if len(ret.Items) == limit {
			break
		}
	}
	if len(ret.Items) == limit || len(cands) == limit*chainsScanned {
		ret.Next = strconv.FormatInt(lastID, 10)
	}
	return writeJSON(w, ret)
}

// chainOutputOfWhere includes the slot: tx is no key prefix, so without it the whole chain is read.
const chainOutputOfWhere = `WHERE co.chain = (SELECT chain FROM output WHERE tx = ?1 AND idx = ?2)
	AND co.slot = (SELECT slot FROM tx WHERE id = ?1) AND co.tx = ?1 AND co.idx = ?2`

// chainOutputOf is the chain output row of an output, nil if it is no chain output.
func (s *Server) chainOutputOf(ctx context.Context, txRow int64, idx int) (*chainOutput, error) {
	items, err := s.chainOutputs(ctx, chainOutputOfWhere, txRow, idx)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	return items[0], nil
}

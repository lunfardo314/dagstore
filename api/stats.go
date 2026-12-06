package api

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/lunfardo314/dagstore"
	"github.com/lunfardo314/dagstore/archive"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/api/logo"
	"github.com/lunfardo314/proxima/ledger"
)

//go:embed dashboard.html
var dashboardHTML []byte

// dashboardPage carries the Proxima logo, as the node's own pages do.
var dashboardPage = logo.Page(dashboardHTML, logo.LockupOnLight, logo.MarkOnLight)

func serveDashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(dashboardPage)
}

// branchPoint is one of the positions of the store: starting branch, sealed tip, canonical tip.
type branchPoint struct {
	TxID        string `json:"txid"`
	Short       string `json:"short"`
	Slot        uint32 `json:"slot"`
	CanonicalNo int64  `json:"canonical_no,omitempty"`
	LagSlots    int64  `json:"lag_slots"`
	Lag         string `json:"lag"`
}

// LiveStatus is the live process's state: its feeders, their LRB, the branch list fetch, the
// history walker and the intake counters (cumulative since start).
type LiveStatus struct {
	Feeders         int            `json:"feeders"`
	FeedersAlive    int            `json:"feeders_alive"`
	FeederList      []FeederStatus `json:"feeder_list"`
	OtherDAGStores  []FeederStatus `json:"other_dagstores"` // dagstores among the peers that are not feeders, asked after them
	Replicas        []FeederStatus `json:"replicas"`        // the dagstores this one feeds
	ToReplicas      int64          `json:"to_replicas"`     // transactions passed on to them
	LRB             string         `json:"lrb,omitempty"`
	LRBSlot         uint32         `json:"lrb_slot,omitempty"`
	BranchFetch     BranchFetch    `json:"branch_fetch"`
	WalkerSlot      *uint32        `json:"walker_slot,omitempty"`
	PendingPulls    int            `json:"pending_pulls"`
	Intake          int            `json:"intake_queue"`
	Pushed          int64          `json:"pushed"`
	PulledIn        int64          `json:"pulled_in"`
	Duplicates      int64          `json:"duplicates"`
	NotFromFeeders  int64          `json:"not_from_feeders"`
	BadBytes        int64          `json:"bad_bytes"`
	Stored          int64          `json:"stored"`
	Linked          int64          `json:"linked"`
	SigFailed       int64          `json:"sig_failed"`
	PullsSent       int64          `json:"pulls_sent"`
	BroadPulls      int64          `json:"broad_pulls"`
	Lost            int64          `json:"lost"`
	Purged          int64          `json:"purged_orphans"`
	VersionMismatch int64          `json:"version_mismatch"`
	Unparsed        int64          `json:"stored_unparsed"`
	TipHeld         int64          `json:"tip_held"`        // LRB answers on which the feeders did not agree
	Renumbered      int64          `json:"renumbered"`      // real forks: the canonical lineage renumbered from a fork point
	SealedBranches  int64          `json:"sealed_branches"` // branches sealed since start
	Confirmed       int64          `json:"confirmed"`       // transactions confirmed by the canonical walk since start
	// speeds in slots a minute, smoothed over a few minutes by the live loop: the dashboard's
	// estimates until it has measured its own
	SealedSlotsPerMin float64 `json:"sealed_slots_per_min,omitempty"`
	TipSlotsPerMin    float64 `json:"tip_slots_per_min,omitempty"`
	SealedBrPerMin    float64 `json:"sealed_branches_per_min,omitempty"`
	ConfirmedPerMin   float64 `json:"confirmed_per_min,omitempty"`
}

// FeederStatus is one feeder as the live process sees it.
type FeederStatus struct {
	Peer       string `json:"peer"`
	Name       string `json:"name,omitempty"` // as in peering.peers
	Alive      bool   `json:"alive"`
	LRBSlot    uint32 `json:"lrb_slot,omitempty"`
	LRBAge     string `json:"lrb_age,omitempty"`
	OldestSlot uint32 `json:"oldest_slot,omitempty"`
	PurgeFloor uint32 `json:"purge_floor,omitempty"`
	Pushes     int64  `json:"pushes"`
	PulledIn   int64  `json:"pulled_in"`
	PullsSent  int64  `json:"pulls_sent"`
	Timeouts   int64  `json:"timeouts"`
	// slot ranges its txstore lacks, found by the branch-list fetch; pulls skip it there
	Holes [][2]uint32 `json:"holes,omitempty"`
}

type BranchFetch struct {
	Started          bool   `json:"started"`
	Done             bool   `json:"done"`
	NextSlot         uint32 `json:"next_slot"`
	TargetSlot       uint32 `json:"target_slot"`
	FeederOldestSlot uint32 `json:"feeder_oldest_slot"`
	FeederPurgeFloor uint32 `json:"feeder_purge_floor"`
	Entries          int    `json:"entries"`
}

// Status is what /status returns: where the store stands, cheap to compute, plus the counters of
// the latest stats snapshot.
type Status struct {
	Version               string       `json:"version"`
	CommitHash            string       `json:"commit_hash"`
	CommitTime            string       `json:"commit_time"`
	Mode                  string       `json:"mode"`
	CurrentSlot           uint32       `json:"current_slot"`
	StartingBranch        *branchPoint `json:"starting_branch"`
	NewestSealedCanonical *branchPoint `json:"newest_sealed_canonical"`
	CanonicalTip          *branchPoint `json:"canonical_tip"`
	// Filled by the live modules, which do not exist yet: the feeders' LRB, the feeders alive
	// and the history walker's position.
	FeedersLRB    *branchPoint `json:"feeders_lrb"`
	Feeders       []string     `json:"feeders"`
	HistoryWalker *uint32      `json:"history_walker_slot"`
	Live          *LiveStatus  `json:"live,omitempty"`

	Intake         *int64     `json:"intake,omitempty"`
	MissingPending *int64     `json:"missing_pending,omitempty"`
	MissingLost    *int64     `json:"missing_lost,omitempty"`
	AbandonedForks *int64     `json:"abandoned_forks,omitempty"`
	StatsAt        *time.Time `json:"stats_at,omitempty"`
	Uptime         string     `json:"uptime"`
	Alarms         []string   `json:"alarms"`
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := s.ctx(r)
	defer cancel()
	st, err := s.currentStatus(ctx)
	if err != nil {
		return err
	}
	return writeJSON(w, st)
}

// currentStatus is what /status returns; the metrics are read off it too.
func (s *Server) currentStatus(ctx context.Context) (*Status, error) {
	st := &Status{
		Version:     dagstore.Version,
		CommitHash:  dagstore.CommitHash,
		CommitTime:  dagstore.CommitTime,
		Mode:        "read-only: no feeders, no live sync",
		CurrentSlot: ledger.TimeNow().Slot,
		Feeders:     []string{},
		Uptime:      time.Since(s.started).Round(time.Second).String(),
		Alarms:      s.Libs.Alarms(),
	}
	var err error
	for _, p := range []struct {
		key string
		dst **branchPoint
	}{{"starting_branch", &st.StartingBranch}, {"canonical_tip", &st.CanonicalTip}} {
		v, err := s.meta(ctx, p.key)
		if err != nil {
			return nil, err
		}
		if v != nil {
			if *p.dst, err = s.branchPoint(ctx, `WHERE t.txid = ?`, st.CurrentSlot, v); err != nil {
				return nil, err
			}
		}
	}
	if st.NewestSealedCanonical, err = s.branchPoint(ctx, `WHERE b.tx = (SELECT tx FROM branch
		WHERE canonical_no IS NOT NULL AND sealed = 1 ORDER BY canonical_no DESC LIMIT 1)`, st.CurrentSlot); err != nil {
		return nil, err
	}
	if s.Live != nil {
		st.Mode = "live: following feeders"
		st.Live = s.Live()
		st.HistoryWalker = st.Live.WalkerSlot
		if st.Live.LRB != "" {
			if st.FeedersLRB, err = s.branchPoint(ctx, `WHERE t.txid = ?`, st.CurrentSlot, mustHex(st.Live.LRB)); err != nil {
				return nil, err
			}
		}
	}
	if snap := s.stats.Load(); snap != nil {
		st.Intake = ptr(snap.Tx.ByState["intake"].Count)
		st.MissingPending, st.MissingLost = ptr(snap.Missing.Pending), ptr(snap.Missing.Lost)
		st.AbandonedForks = ptr(snap.Forks.Abandoned)
		st.StatsAt = &snap.ComputedAt
	}
	return st, nil
}

func ptr[T any](v T) *T { return &v }

func mustHex(s string) []byte {
	b, _ := hex.DecodeString(s)
	return b
}

func (s *Server) branchPoint(ctx context.Context, where string, current uint32, args ...any) (*branchPoint, error) {
	var (
		txid  []byte
		slot  uint32
		canon sql.NullInt64
	)
	err := s.db.QueryRowContext(ctx, `SELECT t.txid, t.slot, b.canonical_no FROM branch b JOIN tx t ON t.id = b.tx `+where, args...).
		Scan(&txid, &slot, &canon)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	p := &branchPoint{Slot: slot, CanonicalNo: canon.Int64, LagSlots: int64(current) - int64(slot)}
	p.TxID, p.Short = txidStrings(txid)
	p.Lag = (time.Duration(p.LagSlots) * ledger.SlotDuration()).Round(time.Second).String()
	return p, nil
}

type countSize struct {
	Count int64 `json:"count"`
	Bytes int64 `json:"bytes,omitempty"`
}

type tableSize struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// Stats is the snapshot /stats returns, recomputed every StatsInterval: the aggregates scan whole
// tables, so they are not computed per request.
type Stats struct {
	ComputedAt time.Time `json:"computed_at"`
	Took       string    `json:"took"`
	Tx         struct {
		ByState   map[string]countSize `json:"by_state"`
		ByKind    map[string]countSize `json:"by_kind"` // stored transactions only
		Confirmed int64                `json:"confirmed"`
		CountedAt *time.Time           `json:"counted_at"` // the counts come from a pass over the tx table, less often than the rest
	} `json:"tx"`
	Branches struct {
		Total           int64 `json:"total"`
		Canonical       int64 `json:"canonical"`
		Sealed          int64 `json:"sealed"`
		SealedCanonical int64 `json:"sealed_canonical"`
		WithGaps        int64 `json:"with_gaps"`
		Competitors     int64 `json:"competitors"` // losing branches counted on the canonical branches
	} `json:"branches"`
	Forks struct {
		Abandoned int64 `json:"abandoned"` // lineages a real fork left
		MaxLength int64 `json:"max_length"`
	} `json:"forks"`
	Missing struct {
		Pending           int64   `json:"pending"`
		Lost              int64   `json:"lost"`
		OldestPendingSlot *uint32 `json:"oldest_pending_slot,omitempty"`
	} `json:"missing"`
	Dictionaries struct {
		Accounts int64            `json:"accounts"`
		Chains   map[string]int64 `json:"chains"`
	} `json:"dictionaries"`
	Database struct {
		FileBytes          int64             `json:"file_bytes"`
		WALBytes           int64             `json:"wal_bytes"`
		PageSize           int64             `json:"page_size"`
		Pages              int64             `json:"pages"`
		FreePages          int64             `json:"free_pages"`
		DiskFreeBytes      int64             `json:"disk_free_bytes"`
		BytesPerStoredTx   float64           `json:"bytes_per_stored_tx"`
		HistoryDays        float64           `json:"history_days"`
		BytesPerHistoryDay float64           `json:"bytes_per_history_day"`
		Tables             []tableSize       `json:"tables"`
		TablesAt           *time.Time        `json:"tables_at"`        // the sizes come from a pass over the tables, less often than the rest
		ArchiveSegments    []archive.Segment `json:"archive_segments"` // the ranges pruned to segments, oldest first
	} `json:"database"`
	Libraries []LibraryInfo `json:"libraries"`
	Config    Config        `json:"config"`
}

func (s *Server) serveStats(w http.ResponseWriter, _ *http.Request) error {
	snap := s.stats.Load()
	if snap == nil {
		// expected for some seconds after every start, not a fault: answered as "come back
		// shortly" (Retry-After), which the request log keeps at debug level
		w.Header().Set("Retry-After", "10")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		return json.NewEncoder(w).Encode(map[string]string{"error": "the first stats snapshot is being computed"})
	}
	return writeJSON(w, snap)
}

// Each query of a stats snapshot is a read transaction, and while one is open SQLite cannot fold the
// WAL back into the database: a scan of the whole history, minutes on spinning disks, let the WAL
// grow by gigabytes. So the snapshot reads only small tables, and the figures that need the large
// ones are computed less often, in short reads: the transaction counts over ranges of rows, the table
// sizes one table at a time. queryDeadline bounds each read.
const (
	queryDeadline    = 2 * time.Minute
	txCountsPeriod   = time.Hour
	tableSizesPeriod = 6 * time.Hour
	txCountRange     = 500_000
)

// heavyStats are the figures computed less often, kept between snapshots.
type heavyStats struct {
	byState, byKind map[string]countSize
	confirmed       int64
	countedAt       time.Time
	tables          []tableSize
	tablesAt        time.Time
}

// RunStats computes the stats snapshot now and then every StatsInterval, until ctx is done; the
// transaction counts and the table sizes when due.
func (s *Server) RunStats(ctx context.Context) {
	var h heavyStats
	for {
		s.snapshot(ctx, &h)
		if ctx.Err() != nil {
			return
		}
		if time.Since(h.countedAt) >= txCountsPeriod {
			t := time.Now()
			if err := s.countTx(ctx, &h); err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("stats: transaction counts failed, the previous ones kept", "err", err)
			} else {
				slog.Info("stats: transactions counted", "took", time.Since(t).Round(time.Second))
				s.snapshot(ctx, &h)
			}
		}
		if time.Since(h.tablesAt) >= tableSizesPeriod {
			t := time.Now()
			if err := s.tableSizes(ctx, &h); err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("stats: table sizes failed, the previous ones kept", "err", err)
			} else {
				slog.Info("stats: table sizes measured", "took", time.Since(t).Round(time.Second))
				s.snapshot(ctx, &h)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.cfg.StatsInterval):
		}
	}
}

// snapshot computes the snapshot from the small tables and stores it with the heavy figures last
// computed.
func (s *Server) snapshot(ctx context.Context, h *heavyStats) {
	t := time.Now()
	sctx, cancel := context.WithTimeout(ctx, queryDeadline)
	snap, err := s.computeStats(sctx, h)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("stats snapshot failed, the previous one kept", "err", err, "took", time.Since(t).Round(time.Second))
		}
		return
	}
	took := time.Since(t).Round(time.Millisecond)
	snap.Took = took.String()
	snap.Libraries = s.Libs.Info()
	s.stats.Store(snap)
	slog.Info("stats", "stored", snap.Tx.ByState["linked"].Count, "confirmed", snap.Tx.Confirmed,
		"branches", snap.Branches.Total, "missing", snap.Missing.Pending, "lost", snap.Missing.Lost,
		"file", fmt.Sprintf("%.1fGB", float64(snap.Database.FileBytes)/1e9), "took", took)
}

// countTx counts the transactions by state and kind over ranges of rows, each its own short read.
func (s *Server) countTx(ctx context.Context, h *heavyStats) error {
	byState, byKind := make(map[string]countSize), make(map[string]countSize)
	var confirmed int64
	var maxID int64
	if err := s.db.QueryRowContext(ctx, `SELECT coalesce(max(id), 0) FROM tx`).Scan(&maxID); err != nil {
		return err
	}
	for lo := int64(0); lo <= maxID; lo += txCountRange {
		qctx, cancel := context.WithTimeout(ctx, queryDeadline)
		rows, err := s.db.QueryContext(qctx, `SELECT state, kind, count(*), coalesce(sum(size), 0), sum(confirming_branch IS NOT NULL)
			FROM tx WHERE id >= ? AND id < ? GROUP BY state, kind`, lo, lo+txCountRange)
		if err != nil {
			cancel()
			return err
		}
		for rows.Next() {
			var state, kind sql.NullInt64
			var n, size, conf int64
			if err = rows.Scan(&state, &kind, &n, &size, &conf); err != nil {
				break
			}
			sn := store.Name(store.StateNames, state)
			c := byState[sn]
			byState[sn] = countSize{c.Count + n, c.Bytes + size}
			if state.Int64 == store.StateLinked || state.Int64 == store.StateIntake {
				kn := store.Name(store.KindNames, kind)
				c = byKind[kn]
				byKind[kn] = countSize{c.Count + n, c.Bytes + size}
			}
			confirmed += conf
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		cancel()
		if err != nil {
			return err
		}
	}
	h.byState, h.byKind, h.confirmed, h.countedAt = byState, byKind, confirmed, time.Now().UTC()
	return nil
}

// tableSizes measures each table and index, one at a time; tx_bytes, most of the file, is taken as
// what the others leave of the pages in use instead of being visited page by page.
func (s *Server) tableSizes(ctx context.Context, h *heavyStats) error {
	var names []string
	rows, err := s.db.QueryContext(ctx, `SELECT name FROM sqlite_schema WHERE type IN ('table', 'index') AND name != 'tx_bytes'`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		names = append(names, name)
	}
	rows.Close()
	var pageSize, pages, free int64
	for _, p := range []struct {
		pragma string
		dst    *int64
	}{{"page_size", &pageSize}, {"page_count", &pages}, {"freelist_count", &free}} {
		if err = s.db.QueryRowContext(ctx, "PRAGMA "+p.pragma).Scan(p.dst); err != nil {
			return err
		}
	}
	tables := make([]tableSize, 0, len(names)+1)
	// sqlite_schema itself is page 1 and its overflow, counted with the rest
	others := int64(0)
	for _, name := range names {
		qctx, cancel := context.WithTimeout(ctx, queryDeadline)
		var n sql.NullInt64
		err = s.db.QueryRowContext(qctx, `SELECT sum(pgsize) FROM dbstat WHERE name = ? AND aggregate = TRUE`, name).Scan(&n)
		cancel()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		tables = append(tables, tableSize{Name: name, Bytes: n.Int64})
		others += n.Int64
	}
	tables = append(tables, tableSize{Name: "tx_bytes", Bytes: max(0, (pages-free)*pageSize-others)})
	sort.Slice(tables, func(i, j int) bool { return tables[i].Bytes > tables[j].Bytes })
	h.tables, h.tablesAt = tables, time.Now().UTC()
	return nil
}

func (s *Server) computeStats(ctx context.Context, h *heavyStats) (*Stats, error) {
	st := &Stats{ComputedAt: time.Now().UTC(), Config: s.cfg}
	st.Tx.ByState = make(map[string]countSize)
	st.Tx.ByKind = make(map[string]countSize)
	for k, v := range h.byState {
		st.Tx.ByState[k] = v
	}
	for k, v := range h.byKind {
		st.Tx.ByKind[k] = v
	}
	st.Tx.Confirmed = h.confirmed
	if !h.countedAt.IsZero() {
		st.Tx.CountedAt = ptr(h.countedAt)
	}
	var err error
	var rows *sql.Rows

	b := &st.Branches
	if err = s.db.QueryRowContext(ctx, `SELECT count(*), coalesce(sum(canonical_no IS NOT NULL), 0), coalesce(sum(sealed), 0),
		coalesce(sum(sealed AND canonical_no IS NOT NULL), 0), coalesce(sum(gaps > 0), 0), coalesce(sum(competitors), 0) FROM branch`).
		Scan(&b.Total, &b.Canonical, &b.Sealed, &b.SealedCanonical, &b.WithGaps, &b.Competitors); err != nil {
		return nil, err
	}
	f := &st.Forks
	if err = s.db.QueryRowContext(ctx, `SELECT count(*), coalesce(max(length), 0) FROM fork`).Scan(&f.Abandoned, &f.MaxLength); err != nil {
		return nil, err
	}
	var oldest sql.NullInt64
	if err = s.db.QueryRowContext(ctx, `SELECT coalesce(sum(t.state = ?1), 0), coalesce(sum(t.state = ?2), 0), min(CASE WHEN t.state = ?1 THEN t.slot END)
		FROM missing m JOIN tx t ON t.id = m.tx`, store.StateMissing, store.StateLost).
		Scan(&st.Missing.Pending, &st.Missing.Lost, &oldest); err != nil {
		return nil, err
	}
	if oldest.Valid {
		st.Missing.OldestPendingSlot = ptr(uint32(oldest.Int64))
	}
	if err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM account`).Scan(&st.Dictionaries.Accounts); err != nil {
		return nil, err
	}
	st.Dictionaries.Chains = make(map[string]int64)
	if rows, err = s.db.QueryContext(ctx, `SELECT kind, count(*) FROM chain GROUP BY kind`); err != nil {
		return nil, err
	}
	for rows.Next() {
		var kind sql.NullInt64
		var n int64
		if err = rows.Scan(&kind, &n); err != nil {
			rows.Close()
			return nil, err
		}
		st.Dictionaries.Chains[store.Name(store.ChainKindNames, kind)] = n
	}
	rows.Close()
	if err = s.databaseStats(ctx, st, h); err != nil {
		return nil, err
	}
	if st.Database.ArchiveSegments, err = archive.Segments(s.db); err != nil {
		return nil, err
	}
	if st.Database.ArchiveSegments == nil {
		st.Database.ArchiveSegments = []archive.Segment{}
	}
	return st, nil
}

func (s *Server) databaseStats(ctx context.Context, st *Stats, h *heavyStats) error {
	d := &st.Database
	if fi, err := os.Stat(s.cfg.DBPath); err == nil {
		d.FileBytes = fi.Size()
	}
	if fi, err := os.Stat(s.cfg.DBPath + "-wal"); err == nil {
		d.WALBytes = fi.Size()
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(filepath.Dir(s.cfg.DBPath), &fs) == nil {
		d.DiskFreeBytes = int64(fs.Bavail) * fs.Bsize
	}
	for _, p := range []struct {
		pragma string
		dst    *int64
	}{{"page_size", &d.PageSize}, {"page_count", &d.Pages}, {"freelist_count", &d.FreePages}} {
		if err := s.db.QueryRowContext(ctx, "PRAGMA "+p.pragma).Scan(p.dst); err != nil {
			return err
		}
	}
	if stored := st.Tx.ByState["linked"].Count + st.Tx.ByState["intake"].Count; stored > 0 {
		d.BytesPerStoredTx = float64(d.FileBytes) / float64(stored)
	}
	// history held: the canonical lineage from the starting branch to the canonical tip
	var first, last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT min(slot), max(slot) FROM branch WHERE canonical_no IS NOT NULL`).Scan(&first, &last); err != nil {
		return err
	}
	if first.Valid {
		d.HistoryDays = float64(last.Int64-first.Int64+1) * ledger.SlotDuration().Hours() / 24
		d.BytesPerHistoryDay = float64(d.FileBytes) / d.HistoryDays
	}
	d.Tables = h.tables
	if d.Tables == nil {
		d.Tables = []tableSize{}
	}
	if !h.tablesAt.IsZero() {
		d.TablesAt = ptr(h.tablesAt)
	}
	return nil
}

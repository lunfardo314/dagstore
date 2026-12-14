// Package store holds the dagstore's SQLite database: schema, creation and the codes stored in it.
package store

import (
	"database/sql"
	"fmt"
	"os"
	"sync/atomic"

	_ "modernc.org/sqlite"
)

// SchemaVersion is stored in meta and bumped on any change of the schema below.
const SchemaVersion = "5"

// Transaction kinds (tx.kind).
const (
	KindPlain     = 0
	KindSequencer = 1
	KindBranch    = 2
	KindMining    = 3
)

// Transaction states (tx.state). A placeholder row (missing, lost, pruned) has no bytes: it exists so
// that every edge points to a row and every gap can be queried.
const (
	StateLinked  = 0
	StateIntake  = 1
	StateMissing = 2
	StateLost    = 3
	StatePruned  = 4 // below the starting branch
)

// Sources of a transaction's bytes (tx.source).
const (
	SourcePush   = 0
	SourcePull   = 1
	SourceBroad  = 2
	SourceImport = 3
)

// Names of the codes above, as the query API shows them.
var (
	KindNames      = []string{"plain", "sequencer", "branch", "mining"}
	StateNames     = []string{"linked", "intake", "missing", "lost", "pruned"}
	SourceNames    = []string{"push", "pull", "broad", "import"}
	ChainKindNames = []string{"other", "sequencer", "delegation", "mine", "foundry"}
)

// Name returns names[code], or "" for a NULL or unknown code.
func Name(names []string, code sql.NullInt64) string {
	if !code.Valid || code.Int64 < 0 || code.Int64 >= int64(len(names)) {
		return ""
	}
	return names[code.Int64]
}

// Code returns the code of name in names, or -1.
func Code(names []string, name string) int {
	for i, n := range names {
		if n == name {
			return i
		}
	}
	return -1
}

// chainOutputSchema is the chain_output table: every chain output of the canonical history with the
// values it carries, keyed so that one chain's outputs over a slot range are one range of the key,
// in the chain's own time order (the height orders those of one slot).
const chainOutputSchema = `
CREATE TABLE chain_output (
	chain            INTEGER NOT NULL,
	slot             INTEGER NOT NULL,
	tx               INTEGER NOT NULL,
	idx              INTEGER NOT NULL,
	kind             INTEGER NOT NULL,
	tx_kind          INTEGER,
	balance          INTEGER NOT NULL,
	frozen           INTEGER NOT NULL,
	height           INTEGER NOT NULL,
	branch_height    INTEGER NOT NULL,
	origin_slot      INTEGER NOT NULL,
	inflation        INTEGER NOT NULL,
	branch_bonus     INTEGER NOT NULL,
	seq_name         TEXT,
	seq_min_fee      INTEGER,
	seq_asked_bonus  INTEGER,
	seq_margin       INTEGER,
	dlg_target       INTEGER,
	dlg_master       INTEGER,
	dlg_cut          INTEGER,
	dlg_state        INTEGER,
	dlg_frozen_epoch INTEGER,
	PRIMARY KEY (chain, slot, height, tx, idx)
) WITHOUT ROWID;
CREATE INDEX chain_output_slot ON chain_output(slot);
`

// Every id is an integer rowid, so edges and indexes carry 8 bytes at most instead of 32-byte txids.
// The edge and output tables are WITHOUT ROWID: their primary key is the row, so they hold no
// second copy of it.
const schema = `
CREATE TABLE tx (
	id                INTEGER PRIMARY KEY,
	txid              BLOB    NOT NULL UNIQUE,
	slot              INTEGER NOT NULL,
	tick              INTEGER NOT NULL,
	kind              INTEGER,
	sequencer         INTEGER,
	baseline          INTEGER,
	size              INTEGER,
	state             INTEGER NOT NULL,
	confirming_branch INTEGER,
	sig_checked       INTEGER NOT NULL DEFAULT 0,
	parsed            INTEGER NOT NULL DEFAULT 0,
	source            INTEGER,
	received_at       INTEGER
);
CREATE INDEX tx_sequencer ON tx(sequencer, slot) WHERE sequencer IS NOT NULL;
CREATE INDEX tx_intake ON tx(txid) WHERE state = 1;

-- tx_bytes: dict is the zdict row the bytes are compressed with, NULL when stored raw
CREATE TABLE tx_bytes (
	id    INTEGER PRIMARY KEY,
	bytes BLOB NOT NULL,
	dict  INTEGER
);

CREATE TABLE zdict (
	id         INTEGER PRIMARY KEY,
	dict       BLOB    NOT NULL,
	trained_at INTEGER NOT NULL,
	samples    INTEGER NOT NULL
);

CREATE TABLE input (
	tx       INTEGER NOT NULL,
	idx      INTEGER NOT NULL,
	producer INTEGER NOT NULL,
	out_idx  INTEGER NOT NULL,
	PRIMARY KEY (tx, idx)
) WITHOUT ROWID;
CREATE INDEX input_producer ON input(producer, out_idx);

CREATE TABLE endorsement (
	tx       INTEGER NOT NULL,
	idx      INTEGER NOT NULL,
	endorsed INTEGER NOT NULL,
	PRIMARY KEY (tx, idx)
) WITHOUT ROWID;
CREATE INDEX endorsement_endorsed ON endorsement(endorsed);

CREATE TABLE output (
	tx        INTEGER NOT NULL,
	idx       INTEGER NOT NULL,
	amount    INTEGER NOT NULL,
	lock_kind INTEGER,
	account   INTEGER,
	chain     INTEGER,
	PRIMARY KEY (tx, idx)
) WITHOUT ROWID;
CREATE INDEX output_account ON output(account) WHERE account IS NOT NULL;
CREATE INDEX output_chain ON output(chain) WHERE chain IS NOT NULL;

CREATE TABLE account (
	id     INTEGER PRIMARY KEY,
	holder BLOB NOT NULL UNIQUE
);

-- chain: one row per chain ID seen, so that other tables refer to a chain by an integer; its kind
-- as first seen (a chain's kind over time is in chain_output)
CREATE TABLE chain (
	id       INTEGER PRIMARY KEY,
	chain_id BLOB NOT NULL UNIQUE,
	kind     INTEGER NOT NULL
);

` + chainOutputSchema + `

CREATE TABLE lock_kind (
	id   INTEGER PRIMARY KEY,
	name TEXT NOT NULL UNIQUE
);

-- a branch's oracle data (Proxima's kb/oracle_data.md), stored once it matches the commitment in
-- the branch's stem; kept and deleted with the branch
CREATE TABLE branch_oracle (
	branch INTEGER PRIMARY KEY,
	bytes  BLOB NOT NULL
);

CREATE TABLE branch (
	tx             INTEGER PRIMARY KEY,
	slot           INTEGER NOT NULL,
	sequencer      INTEGER,
	predecessor    INTEGER,
	total_coverage INTEGER,
	total_supply   INTEGER,
	slot_inflation INTEGER,
	-- from the stem's DAG delta data and the branch's sequencer output, NULL until the bytes arrive
	frozen_coverage INTEGER,
	num_confirmed   INTEGER, -- transactions the branch confirmed, as its stem declares
	num_seq_tx      INTEGER, -- sequencer transactions among them
	num_seq         INTEGER, -- distinct sequencers in its past cone
	coverage_delta  INTEGER,
	canonical_no   INTEGER,
	fork           INTEGER,
	sealed         INTEGER NOT NULL DEFAULT 0,
	gaps           INTEGER NOT NULL DEFAULT 0,
	walked         INTEGER NOT NULL DEFAULT 0,
	competitors    INTEGER NOT NULL DEFAULT 0 -- branches that lost to this canonical branch in its slot
);
CREATE INDEX branch_unsealed ON branch(slot) WHERE sealed = 0;
CREATE INDEX branch_walked_unsealed ON branch(slot) WHERE sealed = 0 AND walked = 1;
CREATE INDEX branch_unwalked ON branch(slot) WHERE walked = 0;
CREATE INDEX branch_slot ON branch(slot);
CREATE INDEX branch_predecessor ON branch(predecessor);
CREATE UNIQUE INDEX branch_canonical ON branch(canonical_no) WHERE canonical_no IS NOT NULL;

CREATE TABLE fork (
	id         INTEGER PRIMARY KEY,
	tip        INTEGER NOT NULL,
	fork_point INTEGER,
	length     INTEGER NOT NULL,
	sealed_tip INTEGER
);

CREATE TABLE missing (
	tx            INTEGER PRIMARY KEY,
	referenced_by INTEGER,
	first_needed  INTEGER,
	tried         TEXT,
	rounds        INTEGER NOT NULL DEFAULT 0
);

-- waiting: the walk of a branch stopped at a transaction not stored yet; it resumes there when the
-- transaction arrives, and the branch is sealed only when nothing it waits for is pending.
CREATE TABLE waiting (
	tx     INTEGER NOT NULL,
	branch INTEGER NOT NULL,
	PRIMARY KEY (tx, branch)
) WITHOUT ROWID;
CREATE INDEX waiting_branch ON waiting(branch);

CREATE TABLE library (
	upgrade_index   INTEGER PRIMARY KEY,
	activation_slot INTEGER NOT NULL,
	hash            BLOB    NOT NULL,
	json            BLOB    NOT NULL
);

CREATE TABLE meta (
	key   TEXT PRIMARY KEY,
	value BLOB
);
`

// laterIndexes were added after databases of this schema version existed. They change no data, so
// EnsureIndexes creates them in such a database at open instead of the version being bumped. The
// indexes keep a query the live loop runs every step or every minute from scanning a table that
// grows with the history: the sealing candidates (walked, unsealed branches) and the orphan purge
// (intake rows). The oracle data table is new and starts empty.
var laterIndexes = []string{
	`CREATE TABLE IF NOT EXISTS branch_oracle (branch INTEGER PRIMARY KEY, bytes BLOB NOT NULL)`,
	`CREATE INDEX IF NOT EXISTS branch_walked_unsealed ON branch(slot) WHERE sealed = 0 AND walked = 1`,
	`CREATE INDEX IF NOT EXISTS tx_intake ON tx(txid) WHERE state = 1`,
}

// EnsureIndexes creates the indexes a database of this schema version may lack. On a large database
// the first run reads the tables once, a minute or so.
func EnsureIndexes(db *sql.DB) error {
	for _, q := range laterIndexes {
		if _, err := db.Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	return nil
}

// Create makes a new database at path; it refuses to touch an existing file. Incremental
// auto-vacuum must be set before the first table exists and cannot be switched on later without
// rewriting the file, and it is what lets a pruned or split database give space back while running.
func Create(path string) (*sql.DB, error) {
	if _, err := os.Stat(path); err == nil {
		return nil, fmt.Errorf("%s already exists", path)
	}
	db, err := Open(path)
	if err != nil {
		return nil, err
	}
	for _, stmt := range []string{"PRAGMA auto_vacuum = INCREMENTAL", "PRAGMA journal_mode = WAL", schema} {
		if _, err = db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("create %s: %w", path, err)
		}
	}
	if _, err = db.Exec("INSERT INTO meta(key, value) VALUES ('schema_version', ?)", SchemaVersion); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// CheckpointWanted is set while the live loop's WAL truncation waits for readers to finish. A long
// scan made of many short reads pauses between them until it clears: read back to back, they leave
// the truncation no moment without a reader.
var CheckpointWanted atomic.Bool

// Open opens an existing database with one connection: the dagstore has one writer, and readers
// open their own.
func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=synchronous(NORMAL)&_pragma=busy_timeout(10000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// OpenReadOnly opens a database for queries, with a pool of connections: in WAL mode readers run
// beside the writer and beside each other.
func OpenReadOnly(path string, conns int) (*sql.DB, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(10000)&_pragma=query_only(1)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(conns)
	return db, nil
}

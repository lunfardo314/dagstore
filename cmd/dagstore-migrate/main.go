// Command dagstore-migrate brings a dagstore database from schema 4 to schema 5 in place, with the
// dagstore stopped: it adds the branch columns of the stem's DAG delta data and the branch's coverage
// delta, and fills them from every branch whose bytes are stored. A branch still waiting for its
// bytes gets them when they arrive. The schema version is set last, so an interrupted run is run
// again.
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/lunfardo314/dagstore"
	"github.com/lunfardo314/dagstore/api"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger/transaction"
)

var newColumns = []string{"frozen_coverage", "num_confirmed", "num_seq_tx", "num_seq", "coverage_delta"}

const batch = 5000

func main() {
	dbPath := flag.String("db", "", "dagstore database")
	flag.Parse()
	if *dbPath == "" {
		fmt.Fprintln(os.Stderr, "usage: dagstore-migrate -db <db>")
		os.Exit(2)
	}
	slog.Info(dagstore.BannerString())
	if err := migrate(*dbPath); err != nil {
		slog.Error("migrate", "err", err)
		os.Exit(1)
	}
}

func migrate(dbPath string) error {
	lock, err := store.LockExclusive(dbPath)
	if err != nil {
		return err
	}
	defer lock.Release()
	db, err := store.Open(dbPath)
	if err != nil {
		return err
	}
	defer db.Close()
	var version string
	if err = db.QueryRow(`SELECT value FROM meta WHERE key = 'schema_version'`).Scan(&version); err != nil {
		return err
	}
	switch version {
	case store.SchemaVersion:
		slog.Info("already at the schema version", "version", version)
		return nil
	case "4":
	default:
		return fmt.Errorf("schema version %s: this tool migrates 4 to %s", version, store.SchemaVersion)
	}
	if err = addColumns(db); err != nil {
		return err
	}
	if _, err = api.LoadLedger(db); err != nil {
		return err
	}
	codec, err := store.LoadCodec(db)
	if err != nil {
		return err
	}
	start := time.Now()
	var last int64
	filled, noDAGDelta := 0, 0
	for {
		rows, err := readBatch(db, last)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		dbtx, err := db.Begin()
		if err != nil {
			return err
		}
		for _, r := range rows {
			last = r.id
			raw, err := codec.Decode(r.dict, r.bytes)
			if err != nil {
				_ = dbtx.Rollback()
				return fmt.Errorf("branch row %d: %w", r.id, err)
			}
			tx, err := transaction.Parse(raw)
			if err != nil {
				_ = dbtx.Rollback()
				return fmt.Errorf("branch row %d: %w", r.id, err)
			}
			facts, ok := store.BranchFactsOf(tx)
			if !ok {
				continue
			}
			if facts.DAGDelta == nil {
				noDAGDelta++
			}
			args := append(facts.Args()[3:], r.id)
			if _, err = dbtx.Exec(`UPDATE branch SET frozen_coverage = ?, num_confirmed = ?, num_seq_tx = ?, num_seq = ?, coverage_delta = ?
				WHERE tx = ?`, args...); err != nil {
				_ = dbtx.Rollback()
				return err
			}
			filled++
		}
		if err = dbtx.Commit(); err != nil {
			return err
		}
		slog.Info("filled", "branches", filled, "last_row", last, "took", time.Since(start).Round(time.Second))
	}
	if _, err = db.Exec(`UPDATE meta SET value = ? WHERE key = 'schema_version'`, store.SchemaVersion); err != nil {
		return err
	}
	slog.Info("migrated", "schema_version", store.SchemaVersion, "branches_filled", filled, "without_dag_delta_data", noDAGDelta,
		"took", time.Since(start).Round(time.Second))
	return nil
}

// addColumns adds the columns a database does not have yet, so a rerun after an interruption skips
// the ones added.
func addColumns(db *sql.DB) error {
	have := make(map[string]bool)
	rows, err := db.Query(`SELECT name FROM pragma_table_info('branch')`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		have[name] = true
	}
	rows.Close()
	for _, c := range newColumns {
		if have[c] {
			continue
		}
		if _, err = db.Exec(`ALTER TABLE branch ADD COLUMN ` + c + ` INTEGER`); err != nil {
			return err
		}
		slog.Info("column added", "column", c)
	}
	return nil
}

type branchBytes struct {
	id    int64
	dict  sql.NullInt64
	bytes []byte
}

// readBatch reads the stored bytes of the next branches after row last.
func readBatch(db *sql.DB, last int64) ([]branchBytes, error) {
	rows, err := db.Query(`SELECT b.tx, tb.dict, tb.bytes FROM branch b JOIN tx_bytes tb ON tb.id = b.tx
		WHERE b.tx > ? ORDER BY b.tx LIMIT ?`, last, batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []branchBytes
	for rows.Next() {
		var r branchBytes
		if err = rows.Scan(&r.id, &r.dict, &r.bytes); err != nil {
			return nil, err
		}
		ret = append(ret, r)
	}
	return ret, rows.Err()
}

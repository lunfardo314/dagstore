package live

import (
	"os"
	"testing"
	"time"

	"github.com/lunfardo314/dagstore/store"
)

// The live loop folds a grown WAL back into the database and truncates it between two write
// transactions, and leaves it when a reader holds an old snapshot, reporting that instead of
// stalling.
func TestWALCheckpoint(t *testing.T) {
	f := newForkNode(t, "wal")
	n := f.n
	must(t, n.tx.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&n.dbPath))
	defer func(v int64) { checkpointWALBytes = v }(checkpointWALBytes)
	checkpointWALBytes = 1

	write := func() {
		for i := 0; i < 200; i++ {
			_, err := n.exec(`INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
				"wal_test", make([]byte, 4096))
			must(t, err)
		}
		must(t, n.tx.Commit())
	}
	walSize := func() int64 {
		fi, err := os.Stat(n.dbPath + "-wal")
		if err != nil {
			return 0
		}
		return fi.Size()
	}

	// a reader in the middle of a read, on its own connection, holds the WAL: not truncated
	reader, err := store.OpenReadOnly(n.dbPath, 1)
	must(t, err)
	defer reader.Close()
	write()
	rtx, err := reader.Begin()
	must(t, err)
	var one int
	must(t, rtx.QueryRow(`SELECT count(*) FROM meta`).Scan(&one))
	must(t, n.begin())
	write()
	n.checkpointAt = time.Time{}
	must(t, n.checkpointIfDue())
	if walSize() == 0 {
		t.Fatalf("WAL truncated under an open reader")
	}

	// the reader done, the next check truncates it
	must(t, rtx.Rollback())
	n.checkpointAt = time.Time{}
	must(t, n.checkpointIfDue())
	if s := walSize(); s != 0 {
		t.Errorf("WAL %d bytes after the checkpoint, want 0", s)
	}
	// and not looked at again within the period
	at := n.checkpointAt
	must(t, n.checkpointIfDue())
	if !n.checkpointAt.Equal(at) {
		t.Errorf("checked again within the period")
	}
}

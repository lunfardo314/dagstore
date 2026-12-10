package live

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/lunfardo314/dagstore/store"
	"github.com/lunfardo314/proxima/ledger"
	"github.com/lunfardo314/proxima/ledger/base"
	"github.com/lunfardo314/proxima/peering"
)

// The history stream moves a source's history to a replica in bulk, between two dagstores only
// (SPEC.md section 5.4, history stream): one request names a slot range, the answer is the bytes of
// every transaction the source has linked in it, in txid order, then a closing frame naming the last
// slot sent in full. It is the dagstore's own protocol on the peering host, so proxima's pull pace
// does not apply. The replica takes each transaction through its intake as a pulled one, and builds
// everything else itself.

const (
	frameTx    = byte(0) // txid, then the transaction bytes
	frameClose = byte(1) // the last slot sent in full

	streamOpenTimeout  = 10 * time.Second
	streamIdleTimeout  = time.Minute // no frame for this long ends a stream
	streamRetryPause   = 10 * time.Second
	streamRefusedPause = 10 * time.Minute // a source that does not speak the protocol, or refused
	// streamChunkSlots is how many slots the source reads in one query: short read transactions,
	// so a stream never holds a snapshot that keeps the WAL from being truncated
	streamChunkSlots = 10
)

// historyProtocol carries the network number proxima's protocols carry, from the genesis library.
func historyProtocol() protocol.ID {
	h := ledger.L(0).LibraryHash()
	return protocol.ID(fmt.Sprintf("/proxima/dagstore/history/1/%d", binary.BigEndian.Uint64(h[:8])))
}

var cntStreamed atomic.Int64 // transactions received by history stream

// historyStream is the replica's one stream in flight and where the next starts. While active,
// the walk holds at the frontier, the last slot received in full, so it never pulls what a stream
// is bringing.
type historyStream struct {
	active   bool
	inFlight bool
	next     uint32 // the first slot of the next range, 0 until the first request
	retryAt  time.Time
}

// streamDone is a finished stream, handed to the loop.
type streamDone struct {
	fd       *feeder
	from, to uint32
	lastFull uint32 // the last slot received in full, from-1 if none
	received int
	err      error
}

// ---- source side

// serving holds the peers with a stream being answered: one at a time per peer.
var serving sync.Map

// serveHistory answers a replica's history request from the database. Only the dagstores this one
// feeds are answered.
func (n *Node) serveHistory(s network.Stream) {
	from := s.Conn().RemotePeer()
	if !n.peers.IsTrustedDAGStore(from) {
		_ = s.Reset()
		return
	}
	if _, busy := serving.LoadOrStore(from, true); busy {
		_ = s.Reset()
		return
	}
	defer serving.Delete(from)
	defer s.Close()

	_ = s.SetReadDeadline(time.Now().Add(streamOpenTimeout))
	req, err := readStreamFrame(s)
	if err != nil || len(req) != 8 {
		_ = s.Reset()
		return
	}
	fromSlot, toSlot := binary.BigEndian.Uint32(req[:4]), binary.BigEndian.Uint32(req[4:])
	if toSlot < fromSlot {
		_ = s.Reset()
		return
	}
	toSlot = min(toSlot, fromSlot+uint32(n.params.HistoryStreamSlots)-1)
	// nothing past the sealed tip: above it the replica learns by push and pull
	if sealed := n.sealedSlot.Load(); toSlot > sealed {
		toSlot = sealed
	}
	w := bufio.NewWriterSize(s, 1<<16)
	lastFull := fromSlot - 1
	sent := 0
	for lo := fromSlot; lo <= toSlot && toSlot >= fromSlot; lo += streamChunkSlots {
		hi := min(lo+streamChunkSlots-1, toSlot)
		txs, err := n.readLinked(lo, hi)
		if err != nil {
			slog.Warn("history stream: read failed", "peer", peering.ShortPeerIDString(from), "err", err)
			break
		}
		_ = s.SetWriteDeadline(time.Now().Add(streamIdleTimeout))
		for _, tx := range txs {
			if err = writeStreamFrame(w, frameTx, tx.txid[:], tx.raw); err != nil {
				return
			}
		}
		sent += len(txs)
		lastFull = hi
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], lastFull)
	if writeStreamFrame(w, frameClose, b[:]) == nil {
		_ = w.Flush()
	}
	slog.Debug("history stream served", "peer", peering.ShortPeerIDString(from), "from", fromSlot, "last_full", lastFull, "transactions", sent)
}

type streamedTx struct {
	txid base.TransactionID
	raw  []byte
}

// readLinked reads the bytes of the transactions linked in the slot range, in txid order.
func (n *Node) readLinked(fromSlot, toSlot uint32) ([]streamedTx, error) {
	rows, err := n.readDB().Query(`SELECT t.txid, b.bytes, b.dict FROM tx t JOIN tx_bytes b ON b.id = t.id
		WHERE t.txid >= ? AND t.txid < ? AND t.state = ? ORDER BY t.txid`,
		base.Slot2Bytes(fromSlot), base.Slot2Bytes(toSlot+1), store.StateLinked)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []streamedTx
	for rows.Next() {
		var id, data []byte
		var dict sql.NullInt64
		if err = rows.Scan(&id, &data, &dict); err != nil {
			return nil, err
		}
		var tx streamedTx
		if tx.txid, err = base.TransactionIDFromBytes(id); err != nil {
			return nil, err
		}
		if tx.raw, err = n.codec.Decode(dict, data); err != nil {
			return nil, err
		}
		ret = append(ret, tx)
	}
	return ret, rows.Err()
}

// ---- replica side

// streamStep keeps the history stream going while a dagstore feeder's sealed slot is more than
// CanonicalDepthSlots ahead of the walker: ranges follow one another, each started once the last
// has ended and at most one range ahead of the walker. The first starts after this dagstore's own
// sealed slot, not at the walker: what the walk has passed but not received, pulls pending since
// before the stream (a restart mid-sync), is streamed too. With no such feeder the stream is
// inactive and the walk pulls, as without it.
func (n *Node) streamStep() {
	st := &n.stream
	if n.startSlot == 0 {
		return
	}
	walker := max(n.walkedSlot, n.startSlot)
	var src *feeder
	for _, fd := range n.feeders {
		if fd.isDAGStore && fd.sealed > walker+uint32(n.params.CanonicalDepthSlots) && n.alive(fd.id) && time.Now().After(fd.streamRetryAt) {
			src = fd
			break
		}
	}
	if src == nil {
		if st.active && !st.inFlight {
			st.active = false
			slog.Info("history stream inactive: the walk pulls", "walker_slot", walker)
		}
		return
	}
	if st.inFlight || time.Now().Before(st.retryAt) {
		return
	}
	from := st.next
	if from == 0 {
		from = max(n.sealedSlot.Load()+1, n.startSlot)
		n.frontier.Store(from - 1)
	}
	if from > src.sealed || from > walker+uint32(n.params.HistoryStreamSlots) {
		return
	}
	if !st.active {
		slog.Info("history stream active: the walk follows it", "feeder", src.name, "from_slot", from, "source_sealed_slot", src.sealed)
	}
	to := min(from+uint32(n.params.HistoryStreamSlots)-1, src.sealed)
	st.active, st.inFlight = true, true
	go n.runStream(src, from, to)
}

// runStream asks src for a slot range and hands each transaction to the intake, as a pulled one;
// the intake's queue holds the stream back while the loop is busy. Ends with a streamDone.
func (n *Node) runStream(src *feeder, from, to uint32) {
	done := streamDone{fd: src, from: from, to: to, lastFull: from - 1}
	defer func() { n.lineage <- done }()

	ctx, cancel := context.WithTimeout(context.Background(), streamOpenTimeout)
	s, err := n.peers.Host().NewStream(ctx, src.id, historyProtocol())
	cancel()
	if err != nil {
		done.err = fmt.Errorf("open: %w", err)
		return
	}
	defer s.Close()
	var req [8]byte
	binary.BigEndian.PutUint32(req[:4], from)
	binary.BigEndian.PutUint32(req[4:], to)
	w := bufio.NewWriter(s)
	if err = writeStreamFrame(w, req[:]); err == nil {
		err = w.Flush()
	}
	if err != nil {
		done.err = fmt.Errorf("request: %w", err)
		return
	}
	r := bufio.NewReaderSize(s, 1<<16)
	for {
		_ = s.SetReadDeadline(time.Now().Add(streamIdleTimeout))
		f, err := readStreamFrame(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = errors.New("closed without a closing frame")
			}
			done.err = err
			return
		}
		if len(f) == 0 {
			done.err = errors.New("empty frame")
			return
		}
		switch f[0] {
		case frameClose:
			if len(f) != 5 {
				done.err = errors.New("bad closing frame")
				return
			}
			done.lastFull = binary.BigEndian.Uint32(f[1:])
			n.frontier.Store(done.lastFull)
			return
		case frameTx:
			if len(f) <= 1+base.TransactionIDLength {
				done.err = errors.New("bad transaction frame")
				return
			}
			txid, err := base.TransactionIDFromBytes(f[1 : 1+base.TransactionIDLength])
			if err != nil {
				done.err = err
				return
			}
			// slots arrive in order: everything before this one's slot is complete
			if s := txid.Slot(); s > from && s-1 > done.lastFull {
				done.lastFull = s - 1
				n.frontier.Store(done.lastFull)
			}
			// leave half the intake queue to pushes and pull answers: a pull answer waiting behind
			// streamed transactions past PullTimeout counts as unanswered
			for len(n.in) > cap(n.in)/2 {
				time.Sleep(5 * time.Millisecond)
			}
			n.receive(src.id, f[1+base.TransactionIDLength:], txid, true)
			done.received++
		default:
			done.err = fmt.Errorf("unknown frame type %d", f[0])
			return
		}
	}
}

// onStreamDone moves the next range on past what arrived in full, and pauses after a failure. A
// source that does not know the protocol (an older build) is passed over for long, which makes the
// stream inactive: the pull ladder serves.
func (n *Node) onStreamDone(d streamDone) {
	st := &n.stream
	st.inFlight = false
	if d.lastFull+1 > st.next {
		st.next = d.lastFull + 1
	}
	cntStreamed.Add(int64(d.received))
	d.fd.streamed.Add(int64(d.received))
	if d.err == nil {
		return
	}
	st.retryAt = time.Now().Add(streamRetryPause)
	if d.received == 0 {
		d.fd.streamRetryAt = time.Now().Add(streamRefusedPause)
	}
	slog.Warn("history stream ended early", "feeder", d.fd.name, "from", d.from, "to", d.to, "last_full", d.lastFull,
		"received", d.received, "err", d.err)
}

// Frames are a 4-byte big-endian length and the payload, written from parts.
const maxStreamFrame = peering.MaxPayloadSize + 64

func writeStreamFrame(w *bufio.Writer, parts ...any) error {
	size := 0
	for _, p := range parts {
		switch p := p.(type) {
		case byte:
			size++
		case []byte:
			size += len(p)
		}
	}
	if size > maxStreamFrame {
		return fmt.Errorf("frame of %d bytes", size)
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(size))
	if _, err := w.Write(b[:]); err != nil {
		return err
	}
	for _, p := range parts {
		var err error
		switch p := p.(type) {
		case byte:
			err = w.WriteByte(p)
		case []byte:
			_, err = w.Write(p)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func readStreamFrame(r io.Reader) ([]byte, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(b[:])
	if size > maxStreamFrame {
		return nil, fmt.Errorf("frame of %d bytes", size)
	}
	f := make([]byte, size)
	_, err := io.ReadFull(r, f)
	return f, err
}

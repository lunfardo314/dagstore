# DAGStore — long-term storage of the tangle history

> **DRAFT** 2026-11-22, revision 8 (deployment-neutral, for publication with the `dagstore` repository). Built so far: the offline importer (section 8.2.1), the query API with the dashboard (section 11.2), and the live process: intake, history walk, sealing and heartbeat (section 6.7). Separate repository `dagstore`, depending on `proxima` for code, never the other way round (hard constraint, section 2.3). Proxima-side changes are listed in section 10 and need their own `feat/` branch.

## 1. Problem

- Every node stores every transaction it ever received, raw, in `proximadb.txstore` (Badger, key = txid, value = bytes; [`txstore/txstore.go`](https://github.com/lunfardo314/proxima/blob/develop/txstore/txstore.go)). Nothing deletes from it. Two nodes on one box hold two copies, and neither is guaranteed complete.
- A node that has run since genesis keeps everything back to genesis, and that database only grows. **Bounding it is the main reason for the dagstore.**
- The ledger's history is the past cone of the branches of the canonical lineage, and only that is kept. Everything else that arrives is an orphan and is purged (section 6.5): transactions never included, losing branches, their cones. Section 8.2.1 measured 43% of a node's txstore outside the canonical cones.
- The tools (`proxi db txstore get|list|audit|crosscheck|dagviz`, [`api/dag_explorer`](https://github.com/lunfardo314/proxima/tree/develop/api/dag_explorer)) are basic, because a key-value store keyed by txid supports only lookup by txid and iteration by slot prefix.

## 2. Goal

A special node, the **dagstore**, that keeps the canonical DAG from genesis (or from a chosen starting branch) to the recent past. Its links are consistent and complete, missing data is recorded explicitly, and a rich query API sits on top. Once a dagstore holds a slot's history, the nodes may delete it from their own txstore, so the founders' txstores shrink gradually to a hot window of one to two days.

### 2.1 Guarantees

- **Link consistency.** For every stored transaction, every input (output ID → producer txid) and every endorsement points to a stored transaction, to genesis, to the pruned zone below the starting branch, or to an explicit `missing` record. Nothing dangles silently.
- **Integrity of the canonical record, not validity.** No ledger state, no constraint validation. Intake parses only (stage 1). The signature of a kept transaction is checked once, when its branch is sealed (section 6.4), so the record holds only transactions whose signature verifies (section 5.3).
- **Validity by consensus.** A transaction in the past cone of a canonical branch was validated by the nodes that built that lineage. The dagstore relies on this.
- **Parsing.** Every transaction can be parsed and decompiled with the library valid at its slot (section 7.1).

### 2.2 Not

Not a consensus participant, no ledger state, no sequencer, no attacher, no memDAG. **It does not relay gossip.** It does not use the node's forward sync module or the ledger state of any node (section 6.1).

### 2.3 Dependency direction (hard constraint)

**The dagstore depends on proxima; proxima never depends on the dagstore.** No proxima package, test or tool imports a dagstore package, and proxima's `go.mod` never names the `dagstore` module. What both sides need (the peering messages and their handlers, the cone walker, the signature check, the in-gate) lives in proxima and is used by the dagstore. A proxima change made for the dagstore is general and behind config, so a node that declares no dagstore behaves as before (section 10).

**The two repositories move in lockstep.** The dagstore's `go.mod` pins the exact proxima commit it is built and tested against, with no `replace` directive:

- a proxima change the dagstore needs is pushed first, on proxima's `feat/dagstore` branch;
- the dagstore commit that uses it moves the pin to that commit, in the same commit;
- once `feat/dagstore` is merged into proxima's `develop`, the pin moves to a `develop` commit.

Working on both at once, an untracked `go.work` in the dagstore checkout points the build at a local proxima checkout; before a dagstore commit, it builds and tests with `GOWORK=off`, against the pinned commit.

## 3. Vocabulary

| Term | Meaning |
|------|---------|
| **intake** | Raw transactions received and parsed but not yet linked into the DAG. |
| **branch table** | The branches of the canonical lineage with their predecessors (section 6.2), the other branches listed or pushed until the orphan purge passes their slot, and the branches of an abandoned fork (section 6.6). The sync follows it. |
| **lineage** | A chain of branches linked by stem input, back to the starting branch. The stored branches form a tree; normally it is one canonical chain with short side shoots, the competing branches of each slot. |
| **canonical lineage** | The lineage of the canonical tip. Each of its branches carries its **canonical number**, its position on the lineage counted from the starting branch. |
| **canonical tip** | The newest branch the dagstore treats as final: on the lineage of the feeders' latest reliable branch (LRB) and at least `CanonicalDepthSlots` (never below 64) behind it. Newer branches have no canonical number yet. |
| **fork** | A lineage off the canonical one, from its **fork point** (the canonical branch it leaves from) to its tip. Every competing branch that lost its slot is a fork of length 1; a longer fork appears only if the network itself forked. |
| **sealed branch** | A canonical branch whose past cone is stored back to the starting branch, checked, with every missing record resolved or declared lost. A property of a **branch**, not of a slot; the branch ID carries its slot. The newest sealed canonical branch, the **sealed tip**, is announced to the network. |
| **starting branch** | The oldest canonical branch kept: the branch at slot 1 on a full store, the oldest unpruned one after pruning. |
| **confirming branch** of a transaction | The first canonical branch whose past cone contains it; none if it is on no canonical cone. |
| **kept** transaction | One in the past cone of a canonical branch: part of the agreed history. Everything else is an orphan, purged (section 6.5). |
| **feeder** | A node, or another dagstore, in mutual trusted peering with the dagstore: it pushes every transaction it takes in, and it is where the dagstore pulls history from. A dagstore feeding another is its **source**, the other its **replica** (section 5.4). |
| **trusted dagstore** | A dagstore declared in the node's config: the node pushes to it and believes its sealed-branch announcements. |

## 4. Architecture

```
                 +----------------------- dagstore process ---------------------------+
 feeders  --push-->  peering (proxima/peering, reused)                                 |
 (gossip msg)    |     | gossip handler: feeders only -> in-gate -> parse -> intake     |
 feeders  <-pull->     | targeted pulls (rotating feeders), answers -> same intake      |
 any peer <-pull-      | pull server <- SQLite lookup                                   |
                 |     | heartbeat protocol -> sealed branch every 30 s                 |
                 |                                                                     |
                 |  tip        : feeders' LRB (peering, light)                          |
                 |  branches   : branch table from the feeders' txstore (peering)    |
                 |  history    : follows the branch table, cone walk, targeted pulls   |
                 |  sealer     : signature check of kept txs, seals branches           |
                 |  purger     : orphans and stale intake out, old ranges to archive    |
                 |  query API  : REST over SQLite                                       |
                 +---------------------------------------------------------------------+
```

One process, one SQLite database (section 8), one writer goroutine. Each loop is a small module in the style of [`core/core_modules`](https://github.com/lunfardo314/proxima/tree/develop/core/core_modules).

## 5. Intake: push from feeders after stage 2

### 5.1 Mutual trusted peering

Declared on both sides, in config, between static peers:

- node: `peering.dagstores: [<peer name>, ...]`, names from `peering.peers`;
- dagstore: `peering.feeders: [<peer name>, ...]`, names from its `peering.peers`.

Both ends are static peers of each other, so the relation never churns and the dynamic slots stay free. The node pushes only to a peer it chose; the dagstore takes pushes only from peers it chose.

**Role advertisement (decided).** The heartbeat (section 7.2) tells every peer that the sender is a dagstore. A node receiving one leaves that peer out of its gossip targets, declared or not. The dagstore accepts dynamic peers within its bounds (`max_dynamic_peers`): they use it for pulls and never send it unsolicited gossip. Only trusted dagstores get pushes, the routing of old pulls and a say in purging.

**Typical deployment:** two dagstores, each fed by several nodes, sequencer and access nodes alike, and feeding each other, which makes each a replica of the other (section 5.4).

### 5.2 The hook on the node

In `TxInputQueue.processValidated` ([`core/core_modules/txinput_queue/txinput_queue.go`](https://github.com/lunfardo314/proxima/blob/develop/core/core_modules/txinput_queue/txinput_queue.go)), right after `q.MustPersistTxBytes(tx)`:

```go
q.PushTxBytesToDAGStores(tx.Bytes(), txid, fromPeer)
```

By then the transaction has parsed and passed the signature check, the canonical-encoding check and the sender pace gate, and been persisted. Everything a node keeps reaches its dagstores: what it gossips, but also pulled transactions (never relayed), its own sequencer transactions and API submissions. `fromPeer` is excluded, so a transaction the dagstore just served to the node is not pushed back.

`PushTxBytesToDAGStores` lives in `peering`: for each alive trusted dagstore it calls the existing `SendTxBytesToPeer`, i.e. the existing gossip message, on the existing gossip protocol, through the existing bounded per-peer queue. `GossipTxBytesToPeers` leaves trusted dagstores out of its targets, so each dagstore gets one copy per feeder, not two.

**Cost.** With N feeders, each dagstore receives every transaction N times. The in-gate drops the copies on the txid prefix of the gossip message before parsing; the prefix can be trusted here because only feeders are heard. Upload per feeder grows by one message per transaction per dagstore. Acceptable at today's load; if it ever matters, a node-side option can restrict the push to transactions the node received from a non-feeder or created itself.

### 5.3 On the dagstore: stage 1 only

The gossip stream handler of `proxima/peering` is reused unchanged. The dagstore's input module:

1. hears gossip messages from feeders only. Unsolicited gossip from anyone else, which a node aware of the role does not send, is dropped unread: the dagstore relays nothing and needs nothing beyond what feeders send;
2. dedups by txid (`inGate`, exported from the node's txinput queue);
3. parses (`transaction.Parse`, stage 1) and checks that the computed txid matches;
4. appends to intake.

No signature check at intake. A transaction that parses but is never included is in no stored branch's cone, so it is purged as an orphan (section 6.5).

**Signature check at sealing.** The txid does not cover the signature bytes ([`ledger/txbuildercore/sign.go`](https://github.com/lunfardo314/proxima/blob/develop/ledger/txbuildercore/sign.go)): the signature signs the txid, so it cannot be part of it. Parsing alone therefore does not show that the stored bytes carry a valid signature. The sealer checks it once for every kept transaction, when its branch is sealed (section 6.4), so the record holds only transactions whose signature verifies.

The check needs no EasyFL and no library. The builder signs `txid[:]` (`TxBuilder.SignED25519`) and the ledger requires `validSignature(txID, txSignatureData)` ([`ledger/def/tx_integrity_validator.easyfl`](https://github.com/lunfardo314/proxima/blob/develop/ledger/def/tx_integrity_validator.easyfl)), so the check is one `ed25519.Verify(pubKey, txid, sig)` in Go on the signature data (type byte, 64-byte signature, 32-byte public key, `base.SignatureDataED25519`), with an exact-length check on it. Tens of microseconds per kept transaction, none for orphans.

The dagstore checks the signature, not whether the signer was entitled to spend the inputs: that is validation, left to consensus (section 2.1). Should a question about a historic transaction ever arise, its consumed outputs are all stored, since the DAG is consistent, so it can be answered offline from them.

### 5.4 A dagstore as feeder: replication

A dagstore's feeder can be another dagstore. That is the replication mechanism: no database copying, only the feeder relation of this section with a dagstore on the feeding side, plus a history stream between dagstores for the first sync (below).

**Declaration.** The same as for a node, on both sides: the replica lists the source in `peering.feeders`, the source lists the replica in `peering.dagstores`. Two dagstores may feed each other.

**What a source does,** the same three things a node feeder does, from its own database:

- **Push.** Every transaction its intake accepts for the first time goes to its trusted dagstores, except the peer it came from. Loops end by themselves: a dagstore pushes a txid only when its in-gate sees it first, so in a ring of dagstores each transaction travels each link at most once.
- **Pulls**, answered from its database at any age. Nodes keep only `keep_slots` of history; a source keeps all of it, so for anything older a replica asks its dagstore feeders first (section 6.3).
- **Lineage requests** (section 6.2.1). `PullBranchList` is answered from its branch table rather than a txstore scan, and covers the branches it holds: the canonical lineage, and the others until its orphan purge passes their slot. `PullLRB` is answered with the LRB its own feeders agree on; a replica that also has node feeders counts it as one vote among theirs, one fed by dagstores only follows it.

**What is replicated: transactions, nothing else.** The replica builds its own branch table, cone walks, signature checks, seals, fork and lost records, independently. None of the source's conclusions are copied. Two dagstores reaching the same sealed branches from the same transactions are a check on each other, and a transaction lost on one may still be found by the other through its own feeders. A replica learns of a slot's losing branches only while its source still holds them, until the source's orphan purge passes their slot, so a replica fed by dagstores alone counts fewer `competitors`: its count is a lower bound (decided 2026-12-04).

**Uses:**

- a second copy of the history, kept current by pushes, for example two dagstores feeding each other;
- starting a new dagstore without loading the nodes: its first sync runs entirely against a source, which holds the whole history, by the history stream below;
- a read-only replica with dagstores as its only feeders, for example behind a public explorer, so query load never reaches the dagstores the nodes rely on.

A replica announces its own sealed branch like any dagstore; nodes act only on the dagstores they declared, so a replica nobody declared never causes a node to delete anything.

**History stream (proposed 2026-12-10, not built).** Pulling history one transaction at a time is capped by the pull protocol: `SourcePullsPerSecond` (200) on the replica and 500 a second per stream on the serving side (proxima `peering/pull.go`). A first sync of the 121.5 million transactions ostore1 held on 2026-12-10 takes 7 days at 200 and 2.8 at 500. The history stream moves a source's history in bulk instead, between two dagstores only, with no change to proxima:

- **Its own protocol.** The dagstore registers a libp2p protocol of its own, `/proxima/dagstore/history/1/<network number>`, on the peering host (`Peers.Host`), the network number being the one proxima's protocols carry (from the genesis library's hash), and opens streams on the host directly. Proxima's pull protocol and its limit are not involved. A source answers only peers in its `peering.dagstores` (`IsTrustedDAGStore`), one stream per peer at a time; a replica asks only its dagstore feeders.
- **Request:** a slot range, `from_slot` and `to_slot`, at most `HistoryStreamSlots` slots.
- **Answer:** in txid order, which is slot order, the bytes of every kept transaction the source holds in the range: every transaction it has linked into its canonical history, abandoned forks included (section 6.6); nothing from intake. Raw transaction bytes, not the source's compressed form, so the two databases need not share a schema or dictionaries. The answer ends with a closing frame naming the last slot sent in full. The source stops early at its own sealed tip, and a closing frame below `to_slot` says where to continue.
- **On the replica:** each transaction goes through intake exactly as a pulled one (section 5.3): in-gate, parse, txid check, stored as intake. Nothing else from the source is taken: the replica's walk links, checks signatures and seals on its own, as for any feeder. So the rule above, transactions and nothing else, holds. The stream leaves half the intake queue free (v0.1.2): a pull answer queued behind streamed transactions past `PullTimeout` counts as unanswered, and the feeder is passed over.
- **When:** while a dagstore feeder's announced sealed slot (from its heartbeat) is more than `CanonicalDepthSlots` ahead of the replica's walker. Ranges follow one another, the first starting after the replica's own sealed slot, not at the walker, so that what the walk passed but did not receive, such as pulls pending from before a restart mid-sync, comes by stream too (v0.1.2, after a replica updated mid-sync kept 10,030 pulls pending below the stream's start and its sealing nearly stopped), each asked for once the last has ended and at most one range ahead of the walker. While the stream is active, **the walk does not pass the last slot received in full**: it would otherwise run ahead through branches whose cones are on their way and pull them one by one, which a first test showed (600 slots: 96,308 transactions streamed, 112,416 pulled at the pull pace, revised 2026-12-10). With no such feeder, or once the walker is within `CanonicalDepthSlots` of the source's sealed slot, the stream is inactive and the walk pushes on and pulls as before.
- **Failure:** a broken stream is asked again from the last slot the closing frame (or, without one, the last transaction received) shows complete. What a stream does not deliver is pulled as before, from the source at `SourcePullsPerSecond` and then down the ladder. A source on an older build does not know the protocol: opening the stream fails and the replica pulls, as today.
- **Kept until walked.** The orphan purge deletes intake transactions older than the canonical tip minus `OrphanPurgeSlots` (section 6.5). During a first sync the walker is far behind the tip (on ostore1, 2026-12-05: walker at slot 230,901, canonical tip at 406,798), so streamed history would be deleted before the walker reaches it. The purge therefore spares intake transactions whose slot lies from `OrphanPurgeSlots` below the walker's slot to twice `HistoryStreamSlots` above it: the next range is asked for halfway through the last, so the stream runs up to two ranges ahead. Pulled history benefits too: today a transaction pulled for the walker can be purged before it is linked, and is pulled again.
- **Pace:** bounded by the source reading and decompressing from its database and by the replica storing, not by a request rate. To be measured on the local replication setup (`live/TestReplication`) before a figure is promised.

**Built.** A dagstore pushes what its intake stores for the first time to the dagstores in its `peering.dagstores`, except the peer it came from. It answers `PullLRB` with the LRB its own feeders agree on and its starting slot as the oldest slot it holds; nothing is answered before both are known. It answers `PullBranchList` from its branch table, listing only branches whose bytes are stored, with the predecessor their stem names, and refusing ranges as long as a node refuses. Pulls are answered from the database, as before. The handlers run on peering's goroutines and read only committed data. A replica learns from its feeder's heartbeat that the feeder is a dagstore, and pulls from it at `SourcePullsPerSecond`. `/status`, the dashboard and the metrics show the replicas and the other dagstores.

Checked by `live/TestReplication`: two dagstores over real peering on localhost, each the other's feeder and replica. A is fed 160 slots of real history (135,767 transactions) through its intake while it runs, about 2,000 a second. B starts empty and learns everything from A: the LRB and the branch list by lineage requests, and the transactions by push and, for what a full send queue dropped, by pull. B ends with the same canonical lineage, the same confirmations per canonical branch, the same kept transactions (78,317) and the same sealed tip, built independently. It got about 123,000 transactions by push and 10,500 to 12,300 by pull, with no timeouts, and pushed nothing back to A. That run is what found the dropped losing branches (the trailing check above) and the losses on a quiet link (the rule on unavailable rounds).

## 6. Building the canonical DAG

### 6.1 No ledger state anywhere

The dagstore depends on no node's ledger state, because state retention must not limit how far back the dagstore can go:

- The node's forward sync ([`core/core_modules/forward_sync`](https://github.com/lunfardo314/proxima/tree/develop/core/core_modules/forward_sync)) commits ledger states: it checks committed root records (`multistate.FetchRootRecord`), calls `ForceCommitBranch` and hands off to the attacher. The dagstore has neither state nor attacher.
- `get_branch_list` ([`api/server/server.go`](https://github.com/lunfardo314/proxima/blob/develop/api/server/server.go)) walks the source's **state** root records (`multistate.IterateBranchIDsBack`), refuses ranges over 8740 slots and returns at most 200 branches. It cannot be stretched to genesis: a node deletes the root record of every branch older than `BranchTxIDStateTTLSlots` (17480 slots, about two days) together with its txID record (`multistate.DeleteRootRecord`, [`kb/archive/shipped/txid_ttl_tiered.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/archive/shipped/txid_ttl_tiered.md)). It stays as it is, serving forward sync. The lineage from genesis is read from the txstore instead, by a new endpoint (section 6.2).

**What is carved out for reuse instead** is the txstore past-cone walker of `proxi db txstore audit` ([`proxi/db_cmd/txstore/audit.go`](https://github.com/lunfardo314/proxima/blob/develop/proxi/db_cmd/txstore/audit.go)): the frontier, dependency discovery from inputs and endorsements, missing-dependency records and per-slot branch completion. It already walks cones from txstore alone. Moved into a package of its own (e.g. `txstore/conewalk`), over an interface to get transaction bytes and to report a missing txid, it serves both the audit command and the dagstore. The parts of forward sync that touch no state (source rotation in `requestChain`) are a few lines and not worth a shared package. `forward_sync` is bound by [`kb/sync_semantics.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/sync_semantics.md) and stays untouched.

### 6.2 Tip and branch table

Each branch consumes the stem output of its predecessor ([`kb/dag_semantics.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/dag_semantics.md); [`ledger/lock_stem.go`](https://github.com/lunfardo314/proxima/blob/develop/ledger/lock_stem.go), `PredecessorOutputID`). The tree of branches is therefore readable from branch transactions alone, and every link checks itself: a branch's stem input must be the stem output of its predecessor.

Sync from genesis starts by fetching the whole branch tree from the feeders and storing it in the branch table. The history walker then follows that table, with pulls.

1. **Tip.** Ask each feeder for its LRB over peering (section 6.2.1), every 10 seconds, and take the one most feeders agree on. The canonical tip is the newest branch on its lineage at least `CanonicalDepthSlots` behind it; `CanonicalDepthSlots` is never below 64. A lineage counts as canonical only from that depth down: branches newer than the tip get no canonical number until the tip passes them.
2. **Branch table.** A new peering request (section 6.2.1) asks a feeder for every branch in its **txstore** in a slot range, with its predecessor: a key-prefix scan per slot finds the branches (txids carry the timestamp and the branch flag; `findBranches` of the audit tool does this today), and each branch's stem input names its predecessor. At most `BranchListMaxSlots` (150) slots per request. It lists what the txstore holds: the canonical branches, the branches that lost their slot, and branches no node ever committed, because a node persists a transaction after stage 2, before attaching it. The dagstore fetches the whole range once, from genesis to the present (about 1,950 requests today, one every 3 s, under two hours), from two feeders whose txstore reaches genesis, and takes the union. From the tip it walks back by predecessors and gives each branch of the canonical lineage its canonical number; every other branch goes into a fork (section 6.6).
3. **Check.** A listed entry is a claim until the branch's bytes are pulled; then its stem input is checked against the listed predecessor. A wrong entry is dropped and the feeder that listed it is logged.
4. **Live.** Once the walker reaches the present, new branches arrive by push and enter the table directly; the endpoint is used again only after a gap, such as a dagstore restart.
5. **Forks.** If the feeders' LRB moves to a lineage that forks below the canonical tip, the canonical numbers move with it (section 6.6). `CanonicalDepthSlots` is chosen so this does not happen in normal operation, but nothing breaks if it does.

The request reads only the txstore, never ledger state, so it reaches as far back as the feeder's txstore does: to genesis on a node that has run since genesis. A node whose txstore was started later holds less, so the sync asks the feeders whose txstore reaches furthest back for the oldest ranges.

#### 6.2.1 Lineage over peering, no HTTP

The tip and the branch table come over the pull protocol between mutually trusted peers, not over any node API: sequencer node APIs stay closed, nothing is opened to the dagstores' addresses, and every feeder serves its own txstore, sequencer nodes included. The pull protocol already starts each message with a type byte (`PullTransactions` is type 0, [`peering/pull.go`](https://github.com/lunfardo314/proxima/blob/develop/peering/pull.go)); two request types join it:

- `PullLRB` → the feeder's LRB branch txid, its oldest txstore slot and its purge floor;
- `PullBranchList(from_slot, to_slot)` → the list of (branch txid, predecessor txid) pairs, in one or more reply messages.

Wire layouts ([`peering/dagstore.go`](https://github.com/lunfardo314/proxima/blob/develop/peering/dagstore.go)), integers big-endian, the first byte the message type:

| Type | Message | Layout |
|------|---------|--------|
| 1 | `PullLRB` | `[1]` |
| 2 | `PullBranchList` | `[2] from u32 \| to u32`, at most `BranchListMaxSlots` (150) slots |
| 3 | LRB reply | `[3] LRB txid (32) \| oldest txstore slot u32 \| purge floor u32` |
| 4 | branch list reply | `[4] from u32 \| to u32 \| last u8 \| N × (branch txid, predecessor txid)`, 64 bytes an entry, at most `MaxBranchListEntries` (1023) per message; a range takes several messages, `last` = 1 on the final one |

Replies go back on the feeder's own pull stream. A feeder answers requests only from its trusted dagstores, and a dagstore takes replies only from its feeders.

A feeder answers them only to peers it declared as trusted dagstores, at the same per-stream pace as transaction pulls. The only HTTP calls the dagstore makes are for the ledger identity and the libraries (section 7.1), and those go to the public access nodes: both come with their proof, so nothing in them rests on trusting the node that serves them.

Stem data carries each branch's total coverage and supply. The dagstore stores them and can compare competing branches by absolute coverage ([`kb/branch_comparison.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/branch_comparison.md)) as a check on the feeders, but the decision stays with the feeders' LRB.

### 6.3 History: slot by slot from the feeders, without rushing

The history walker goes forward through the canonical lineage, slot by slot from the starting branch. Losing branches are not walked: their cones are not kept (section 6.5).

- For canonical branch `b`, walk its cone delta over its predecessor (the carved-out cone walker): inputs (producer = `oid.TransactionID()`) and endorsements, stopping at transactions already confirmed. `b` becomes the confirming branch of what it newly reaches, and every chain output among them gets its `chain_output` row (section 8.1).
- A referenced txid not in the store is pulled. Only transactions in a canonical cone are pulled during the history pass, so no bandwidth goes to orphans or to losing branches' cones.
- Once the walk reaches the present, live pushes have usually delivered everything already and the walker only links.

**Pull policy, in order:**

1. **One feeder at a time.** The branch of slot `s` is served by one feeder, the next slot by the next feeder, rotating. For slots older than the nodes' `keep_slots`, dagstore feeders are asked first: nodes no longer hold them. Pulls are targeted with a new `PullTransactionFromPeer(id, txid)`; today `PullTransactionsFromPeers` broadcasts to every alive peer ([`peering/pull.go`](https://github.com/lunfardo314/proxima/blob/develop/peering/pull.go)).
2. **Next feeder on a miss.** The pull protocol has no "not found" answer (the server traces and stays silent, `pull_tx_server.go`), so a miss is a timeout (`PullTimeout`, 5 s); the txid then goes to the next feeder, and so on through all feeders.
3. **Any other dagstore peer** that is not a feeder.
4. **Broad pull, last resort.** A pull sent to every alive peer, for a transaction no feeder and no dagstore has. Rate-limited hard (`BroadPullPerSecond`, 1/s), because it costs every peer a lookup. Answers here are the only intake not from a feeder; the sealer's signature check (section 6.4) covers them.

**Pace.** Bounded by `HistoryPullsPerSecond` (default 20) overall and `PullsPerSecondPerFeeder` (default 5); at most one branch delta in flight per feeder. The server side allows 500/s per stream, so this stays far below what a feeder serves anyway. Both are config values: the dagstore is meant to take days over the first sync, not to load the feeders.

**Explicit loss.** A missing record carries the txid, who references it, first-needed time, the sources tried and a state (`pending`, `lost`). It becomes `lost` once every step of the ladder has failed `MissingRetryRounds` times, rounds `MissingRetryInterval` apart. A lost record is kept forever and queries that cross it say so. It no longer blocks sealing; the branch is marked sealed with gaps (count kept per branch). As long as it is pending, sealing waits, and nodes delete only well below the sealed tip (section 7.2), so a transaction that some node may still hold is never deleted before the dagstore has asked for it.

### 6.4 Sealer

Branch `b` is sealed when its predecessor is sealed, its cone walk is complete, none of its missing records is pending, and every transaction its cone walk reached has passed the signature check of section 5.3 (ed25519 over the txid, in Go). No EasyFL runs in the dagstore: not `ValidatePartialContext`, which also evaluates the integrity script and applies the blocklist, a node policy that must not decide what history is, and not `ValidateFullContext`. A transaction failing the check has its bytes discarded and is pulled again, from the next source in the ladder. A sealed branch is never unsealed, and nothing in its past cone is ever changed or purged; on each lineage the sealed tip only moves forward. Only canonical branches are sealed; a branch of an abandoned fork keeps the seal it had.

### 6.5 Orphan and intake purge

A transaction at slot `s` that is not kept (in no canonical branch's cone), once the canonical tip is past `s + OrphanPurgeSlots`, is deleted with its edges. Junk that parsed but was never included goes the same way, and so do milestones that no branch consolidated, and the cones of losing branches.

**Only the canonical history is kept (decided 2026-12-04).** A non-canonical branch is an orphan like any other transaction, whatever lineage it is on: its cone is never walked or pulled, and once the canonical tip is `OrphanPurgeSlots` past its slot, its transaction and its row are deleted and the canonical branch of that slot counts it in `competitors`. What of its cone was pushed leaves with the same purge. The one exception is an abandoned fork (section 6.6). The cones of losing branches were measured at 39% of the kept transactions on history before library upgrade 7 (section 8.2.1), most of the pull work of a first sync, and little information; the analyses that needed them ([`kb/research/split_slots.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/research/split_slots.md), `branch-bias.md`) read the nodes' txstores, which keep them for a day or two.

**No bound on late inclusion (checked 2026-11-27).** Node policy does not bound how late a transaction can still enter a canonical cone. The non-branch txid retention (`TxIDStateTTLSlots`, 60 slots) concerns only transactions already committed: the attacher tests a dependency against the baseline's txid records and, finding none, takes it as not in the state, with no trust by age ([`core/attacher/attacher.go`](https://github.com/lunfardo314/proxima/blob/develop/core/attacher/attacher.go), `defineInTheStateStatus`). So a transaction never committed can be solidified and included at any later time, as long as its inputs are still unspent in the baseline: by a later transaction spending its outputs, or by its own bytes submitted again. Only two paths are bounded:

- a tag-along, by the sequencer's backlog lifetime (`BacklogTagAlongTTLSlots`, at least 10);
- an unsolicited sequencer transaction, dropped at ingress once older than the memDAG's ledger TTL (12 slots).

**The purge is safe anyway**, because it is not final. When a later branch includes a purged transaction, the walk reaches the reference to it and finds no row. Its slot is inside the history held, so it gets a `missing` placeholder, the branch waits on it, and the pull ladder fetches it from the feeders. They hold it, since the node that included it had to solidify it, and that node also pushes it again once it is persisted. A premature purge costs a pull, never a loss. The exception is a transaction included only after its slot was pruned to the archive (section 8.3), weeks late: it lies below the starting branch and stays a `pruned` placeholder. `OrphanPurgeSlots` is therefore a trade-off between the size of intake and the number of such re-pulls, not a correctness bound.

During the first sync, live pushes pile up in intake for slots the history walker has not reached. They stay until linked or purged; they are not orphans until the tip-relative rule says so, measured against the canonical tip, not the walker. The one exception is the window around the walker, from `OrphanPurgeSlots` below its slot to twice `HistoryStreamSlots` above it: what was pulled or streamed there is waiting for the walk and is not purged (section 5.4, history stream).

### 6.6 Forks

The dagstore stores DAG history, not a decision about it, so a fork is ordinary data.

**Fork table.** One row per abandoned fork: a stretch of lineage this store numbered as canonical, which a real fork then left behind (below). It holds the tip, the fork point (the canonical branch it leaves from) and the length. A branch that only lost its slot is no fork: it is counted on the canonical branch of its slot (section 6.5). The branch table carries a fork reference on each branch of an abandoned fork and a canonical number on each canonical one.

**A real fork.** If the network returns N slots and forks from there, the feeders' LRB moves to a lineage that branches off the canonical one at fork point `F`. The dagstore then:

- turns the old lineage above `F` into a fork row (tip, fork point `F`, length) and clears its branches' canonical numbers. The abandoned fork stays as it is, its branches sealed or not, with their cones, as the record of the history the network left; only its confirmations and `chain_output` rows go, since those describe the canonical history;
- numbers the new lineage from `F` on, builds it like any other (branch table, cone walks, sealing) and announces its newest sealed branch from then on;
- recomputes the confirming branch of transactions confirmed above `F`, and their `chain_output` rows, the data that depends on which lineage is canonical.

In practice there will be no such fork; the design does not depend on that. Consistency of links holds across the whole tree: each branch's stem input points to its predecessor, each transaction's inputs and endorsements point to stored transactions, whichever lineage they belong to.

### 6.7 Built

Package `live`, run by `dagstore -config <file>` beside the query API. One goroutine owns the write connection and commits every second. It does all of this section:

- **Intake:** gossip from feeders only, dedup by txid, stage-1 parse, txid check.
- **Tip and branch table:** `PullLRB` every 10 seconds; the branch list fetched from the feeder's oldest txstore slot to the first LRB, then branches by push.
- **Canonical numbering:** at `CanonicalDepthSlots` behind the LRB, waiting for any branch of the lineage not stored yet.
- **The walk:** slot by slot along the canonical lineage only, linking, checking each signature and writing edges, outputs and, for each chain output confirmed, its `chain_output` row.
- **Gaps:** recorded per branch in a table `waiting`; a walk resumes from a transaction when it arrives. A resumed canonical walk takes over what a later canonical branch reached meanwhile, since a transaction is confirmed by the first canonical branch whose cone holds it.
- **Pulls:** the feeder ladder, at most `PullsPerSecondPerFeeder` per feeder, rounds, then `lost`. The order matters: first the branches the canonical tip waits for (the LRB and its lineage), then the oldest transaction due. Sealing advances in slot order, so in random order each branch waited behind thousands of newer pulls. The budgets are config keys (`dagstore.pulls_per_second_per_feeder`, `dagstore.history_pulls_per_second`). A gap in the LRB's lineage, from pushes a feeder dropped in a burst, is filled by fetching the branch list again over the gap rather than by one pull per branch.
- **Sealing, forks, orphan purge, heartbeat:** canonical branches sealed in slot order; fork rows for abandoned forks only; orphan purge at `OrphanPurgeSlots`, deleting intake and losing branches, up to 5,000 slots of them a minute, each counted on the canonical branch of its slot; the heartbeat every `HeartbeatPeriod`.

**Libraries** (section 7.1). Those of a new database are fetched from a node API (`dagstore.library_api`), each with its proof, and stored. At every start the ledger's cache gets the stored libraries plus every upgrade the build lists (`ledger.BuildUpgradeLibraries`), so an upgrade the build knows is ready at its slot. Every 10 minutes the network's libraries are fetched again with their proofs:

- one the build makes the same is stored, proven;
- one differing from the build's or from a stored one raises an alarm and is not stored;
- one the build does not list is stored, proven, with an alarm to restart, since the cache takes a library only at start.

A transaction whose version the dagstore's libraries do not know raises an alarm, since a feeder pushes only what it accepted, so the network runs a library the dagstore lacks. It is stored unparsed under the feeder's txid. A walk reaching it waits there without pulling it, and a branch waiting on it is not sealed. At the next start, with the library loaded, every unparsed transaction is parsed and the waiting walks resume. One whose bytes do not parse or do not hash to the txid is deleted and pulled again if needed. Checked by replay: the history fed with the library withheld, every transaction stored unparsed, then parsed and walked, matches the import exactly; so does a run with one transaction in eleven stored unparsed while the walk runs. Alarms show in `/status` and on the dashboard.

**Checked by replay.** `live/TestReplay` feeds 500 to 600 slots of a real txstore through the intake, the heaviest branch of each slot taken as the LRB, and compares with the offline importer's database of the same txstore. The two agree exactly away from the ends of the range: canonical lineage, the confirmations of every canonical branch, and every kept transaction. That held in order, and with one transaction in seven, branches included, delivered 160 slots late. No edge dangles after the orphan purge. Speed: about 2,000 to 3,000 transactions a second on one core.

**Several feeders.** Each feeder's latest LRB answer is kept with its age; answers older than three polls do not count. A candidate is supported by every feeder whose LRB has it on its lineage, so feeders a slot or two apart on one lineage agree; the tip is the newest candidate a majority supports, and without a majority it holds where it is, with a warning. The branch list fetch waits for every alive feeder's first answer (at most 15 s), starts at the oldest slot any of them holds, and asks a feeder whose txstore reaches the slots requested. A pull starts at the feeder chosen by the transaction's slot and goes round the feeders on timeouts, skipping those not alive; each feeder's budget per second is kept. A feeder that leaves 5 pulls in a row unanswered is passed over for 30 s, since peering takes a while to see a peer gone; any answer resets the count. `/status` and the dashboard show each feeder: alive, its LRB and age, how far back its txstore reaches, pushes, pulls answered and sent, timeouts. The selection rules are unit-tested. Run live with two feeders over about 25 minutes: both answered and agreed (the tip held once, at the start, while one feeder's LRB was not yet stored); pulls split about evenly; each transaction arrived twice and the copy was dropped; with one feeder stopped for 3 minutes the tip and sealing went on through the other, nothing was lost, and the stopped feeder cost 27 timeouts (278 before the pause rule); when it came back, pulls returned to it within a minute.

**The rest of the pull ladder.** After the feeders come the other dagstores among the peers, known by their heartbeat, then, for a transaction a canonical branch waits for (or a branch of the LRB's lineage), one broad pull to every peer, at `BroadPullPerSecond`. A step that cannot serve the transaction is skipped: a feeder whose txstore starts above the slot or whose purge floor is above it, a feeder whose txstore lacks the slot (a hole the branch-list fetch found: a run of at least 10 slots it answered empty where another feeder listed branches, as a node restored from a snapshot leaves; kept in `meta` across restarts and shown per feeder in `/status`), a peer not alive or paused. A round in which a step was skipped only because its peer was down or paused does not count towards `lost`: it is tried again after `PullTimeout`. Without that rule a quiet link, which peering reports as not alive for some seconds, made three empty rounds in a row and declared lost transactions that the feeder held. Answers from a peer that is not a feeder are taken only for a txid this dagstore pulled, checked against the bytes, and never stored unparsed. Pulls go out in batches every 100 ms within their budgets: `PullsPerSecondPerFeeder` per node feeder and `HistoryPullsPerSecond` over them all, `SourcePullsPerSecond` per dagstore, feeder or not. A missing record names the peers asked in its last round.

**The trailing check of the branch list.** A push that a full send queue drops is recovered by pull only if something references the transaction; a losing branch is referenced by nothing, so it would be missing from the count of its slot's competitors. Once a minute, while the canonical tip moves, the branch list is fetched again for at most `BranchListMaxSlots` slots after the last slot checked, never past the canonical tip. A branch it finds missing is claimed and then walked and pulled like any other. The load is one request a minute.

**Real forks** (section 6.6). When the feeders' LRB leaves the canonical lineage at a numbered branch F below the canonical tip, everything happens in one SQL transaction:

- the branches above F lose their canonical numbers;
- what they confirmed loses its confirmation. This is found by walking from each of them through the transactions it confirmed, as `/confirmed_in` does, so no full scan;
- the new lineage is numbered from F on, and its branches walked as non-canonical are marked unwalked;
- the fork rows the change touches are deleted and built again by the walk's own rule, in slot order: the forks of the newly canonical branches, the forks leaving from a demoted branch, and the demoted branches themselves, now one fork from F;
- the walk, the sealed tip and the canonical tip move back to F.

The canonical walk then confirms the new lineage's cones. Nothing stored or sealed changes. Checked on a synthetic branch table of two lineages split at slot 100, with transactions shared by both cones, transactions on one side only, and a losing branch forking off the old lineage above F. A store that followed lineage A to slot 236 and then saw the LRB move to B ends equal to a store that followed B from the start: canonical lineage, confirmations, sealed and canonical tips, and the walk position after a restart. Only the store that switched holds a fork: A101 to A236 from A100, abandoned as it was; the losing branch is a competitor in both. A second test checks the purge of losing branches: counted per slot on the canonical branch, deleted below the floor, a transaction still named as a predecessor kept, no predecessor left dangling. A lineage that meets the stored one only below the starting branch is refused, with an error.

**Not built yet:** renumbering below the starting branch.

## 7. Libraries, network identity, and the nodes' txstore

### 7.1 Libraries

The dagstore parses and decompiles a transaction at slot `s` with the library valid at `s`, so it stores every historic library in its database (table `library`: upgrade index, activation slot, hash, library JSON), whatever their source. Stored with the data, they make the database and its archive segments readable years later without the binary of that time.

The rendezvous number in the protocol names comes from `ledger.L(0).LibraryHash()` ([`peering/peers.go`](https://github.com/lunfardo314/proxima/blob/develop/peering/peers.go)), so the dagstore needs the ledger identity first: fetched from a feeder with `get_ledger_definition` and checked with `txbuildercore.VerifyLibraryCommitment` ([`kb/library_proof.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/library_proof.md)). `ledger.L` loads libraries from the state store today ([`ledger/lib_singleton.go`](https://github.com/lunfardo314/proxima/blob/develop/ledger/lib_singleton.go)); the dagstore needs an initialiser from the identity plus stored libraries (section 10).

**Source of libraries (decided): both.** The dagstore fetches each library after its upgrade activates (`get_ledger_definition?slot=<s>` from a public access node, which serves the library valid at a slot with its proof), checks the proof against a branch it holds itself, and stores it. Where its own build knows the upgrade (`ledger.Upgrades`), it also compares the two and raises an alarm on any difference. A library its build does not know is accepted on the proof alone and marked as such.

Until the library of a new upgrade is available, transactions from its slot on are stored raw and marked `unparsed`, and parsed later. Linking, signature checks and sealing go on: none of them uses the library.

**A dagstore not upgraded.** Peering keeps working through any upgrade: the rendezvous number comes from the genesis library, which no upgrade changes. What happens next depends on the upgrade:

- **Library only** (the usual kind, no change in the transaction format or the txid derivation): the dagstore fetches and proves the new library, parses with it, and carries on. Nothing to do but upgrade at leisure.
- **A change in Go code** (a new transaction version with a new layout or a new txid derivation, as upgrade 6 changed the txid): the old build cannot be trusted to compute the txid, and everything rests on the txid. The dagstore recognises such a transaction by a transaction version newer than any its build knows, and stops there: it does not store it, keeps sealing up to the last branch before the upgrade slot, and raises an alarm that it must be upgraded. Its feeders are not penalised for sending what it cannot parse.

Nothing is lost while it waits. Nodes delete only below the announced sealed branch minus `keep_slots`; a stalled dagstore keeps announcing the same branch, so the nodes stop deleting and keep everything from there on. The cost is only that their txstores grow until the dagstore is upgraded, after which it catches up from the feeders as in section 6.3.

### 7.2 Purging the nodes' txstore

**Heartbeat.** Every `HeartbeatPeriod` (30 s) the dagstore sends to every connected peer, on a new protocol `/proxima/dagstore/<rendezvous>`, a small message: the newest sealed canonical branch (its txid carries its slot), starting branch, canonical tip, lost count. Layout, integers big-endian: `sealed branch (32) | starting branch (32) | canonical tip (32) | lost u64`, 104 bytes. The role (dagstore, section 5.1) is implicit: whoever speaks the protocol is a dagstore. libp2p authenticates the sender, so the message is not signed.

A node bans a peer for 10 minutes as "another ledger" when the peer refuses one of its protocols. The dagstore protocol is exempt, so a node without dagstore support that refuses the heartbeat stream is not banned; it costs one failed protocol negotiation per heartbeat. Only the side opening a stream ever bans, so such nodes behave as before. Its sends also keep dynamic peers from dropping the dagstore as idle (`idlePeerTimeout`), as connectivity records do.

**On the node,** a new module `txstore_purger` reads heartbeats only from its trusted dagstores and deletes txstore entries with slot below

```
floor = slot(newest announced sealed branch on the node's own lineage) - txstore.keep_slots
```

- **Purging is a separate opt-in (decided).** A node deletes only with `txstore.purge: true` (default false) and at least one trusted dagstore declared; declaring a dagstore in `peering.dagstores` alone never deletes anything.
- `txstore.keep_slots`: default 17480 (about two days, equal to `BranchTxIDStateTTLSlots`), never below 8740 (about one day, `sync.max_slots_behind`, the reach of forward sync, which other nodes serve from their txstore). The minimum leaves no margin: a peer catching up by forward sync pulls up to `sync.max_slots_behind` (8740) slots back plus a past-cone overhang, so at 8740 such pulls may miss; the default leaves a day.
- A sealed branch counts only when it is on the node's own lineage: the node has committed it (`multistate.FetchRootRecord`), which a branch minutes old always satisfies on a node on that lineage. A node on another fork deletes nothing until a dagstore seals a branch of its lineage.
- One trusted dagstore's announcement is enough (decided: no spot-check before deleting; with two dagstores an operator compares their `/status`). The floor only rises. Without a heartbeat nothing is deleted. A node with no trusted dagstore never deletes, which is today's behaviour.
- Orphans in the node's txstore are deleted too.
- **Day stores.** A purging node splits its txstore into one Badger store per day of slots (8,740, the unit `keep_slots` is set in), each in `proximadb.txstores/<first slot>-<last slot>` (10 digits with leading zeros, ranges aligned to multiples of 8,740); a transaction lives in the store of its slot. The single store of a node that purged nothing yet, `proximadb.txstore`, is kept as the legacy store, read and written only for slots up to the last one it held, and deleted whole once the floor passes that slot, about `keep_slots` after the switch. A node without `txstore.purge` keeps the single store as before; once `proximadb.txstores` exists the node keeps that layout even with purging off.
- **Deleting is removing whole directories:** every store lying wholly below the floor is closed and its directory deleted, after the last reader of it is done. Nothing is rewritten and no live store waits, which a delete inside one Badger store cannot give: key-by-key deletes leave tombstones that compaction takes indefinitely long to reach, and `DropPrefix` holds the store's main lock, which every read takes too, for the whole drop (the 2026-12-08 canary froze both nodes for each 45-second drop). Measured: deleting a 3 GB store took 1.4 s while live reads stayed under 10 ms and writes of 100 transactions under 20 ms. Transactions are smaller than Badger's value threshold, so the txstore takes no value-log GC.

**Gradual cleaning of long-running nodes' txstores.** While the first sync runs, the sealed tip climbs from genesis, and the floor climbs behind it, `keep_slots` lower: the txstores of nodes running since genesis shrink from the oldest slot forward, at the pace of the sync, never ahead of it. Once the dagstores reach the present, every node keeps about `keep_slots` of history.

Checked by a survey of the node code (2026-11-22): nothing in the node reads txstore entries older than `keep_slots` except pull serving. Restart rebuilds the memDAG from the state, memDAG reattach reads a few hundred slots back, snapshots do not touch the txstore, and API reads of a purged transaction answer not-found. Pull serving to peers catching up by forward sync is the one coupling, covered by the margin of `keep_slots` above. A transaction received again after it was purged is written again below the floor and purged again on the next round.

**Pull routing on the node.** After purging, only dagstores hold old transactions. A node's pull for a txid older than `current slot - txstore.keep_slots` goes to its trusted dagstores only, and falls back to a broadcast when none is alive. Newer txids are broadcast as today, trusted dagstores included. Nodes that do not declare a dagstore still reach it by broadcast, as a dynamic peer.

## 8. Storage: SQLite

A key-value store does not support the queries of section 11. SQLite fits: one writer and many readers (WAL mode), one file, no server to run, simple backups. Driver: `modernc.org/sqlite` (pure Go) unless measured too slow, then `mattn/go-sqlite3`.

### 8.1 Schema sketch

Every transaction gets a small integer id (the SQLite rowid) and every edge refers to ids, not to 32-byte txids: an edge row shrinks from about 70 to about 20 bytes, and an index entry with it. A transaction referenced but not stored gets a **placeholder row** in `tx` (state `missing`, later `lost`), so every edge points to a row and every gap is a row anyone can query.

| Table | Columns | Notes |
|-------|---------|-------|
| `tx` | `id` (rowid), `txid` UNIQUE, `slot`, `tick`, `kind` (branch / sequencer / plain / mining), `sequencer` (chain id), `baseline` (the explicit baseline, an edge of the cone walk too), `size`, `state` (missing / lost / intake / linked), `kept`, `confirming_branch` (null if on no canonical cone), `sig_checked`, `parsed`, `source` (push / pull / broad / import), `received_at` | txids begin with the timestamp, so inserts land at the end of the txid index; index on `(sequencer, slot)` |
| `tx_bytes` | `id`, `bytes`, `dict` | Separate, so index scans stay small; a rowid table keeps blobs up to about 4 KB inline in a 4 KB page, larger ones spill to overflow pages. `dict` is the zstd dictionary the bytes are compressed with, NULL when raw (section 8.2.1) |
| `zdict` | `id`, `dict`, `trained_at`, `samples` | Compression dictionaries, never deleted |
| `input` | `tx`, `idx`, `producer`, `out_idx` | Consumption edges; index on `(producer, out_idx)` for "who spent this output" |
| `endorsement` | `tx`, `idx`, `endorsed` | Index on `endorsed` |
| `output` | `tx`, `idx`, `amount`, `lock_kind`, `account`, `chain` | Parsed with `txbuildercore` (`ClassifyChain`, lock classifiers); indexes on `account`, `chain` |
| `account`, `chain`, `lock_kind` | `id`, holder ID, chain ID or lock name UNIQUE, chain kind | Dictionaries, so outputs carry integers |
| `branch` | `tx`, `slot`, `sequencer`, `predecessor`, `total_coverage`, `total_supply`, `slot_inflation`, `frozen_coverage`, `num_confirmed`, `num_seq_tx`, `num_seq`, `coverage_delta`, `canonical_no` (null if not canonical), `fork` (null if canonical), `sealed`, `gaps`, `competitors` | The branch table: the canonical lineage, the branches of abandoned forks, and the other branches listed or pushed until the orphan purge passes their slot. The totals come from the stem; `frozen_coverage`, `num_confirmed` (transactions the branch confirmed), `num_seq_tx` (sequencer transactions among them) and `num_seq` (distinct sequencers in its past cone) from the stem's DAG delta data (`DAGDeltaData`, called oracle data before proxima v1.9.4); `coverage_delta` from the branch's sequencer output; all null until the branch's bytes arrive. `competitors` counts the branches that lost to a canonical branch in its slot |
| `branch_oracle` | `branch`, `bytes` | A branch's oracle data (proxima `kb/oracle_data.md`), as the feeder pushed it, stored once its blake2b-256 matches the commitment in element 5 of the branch's stem (section 8.2.4); deleted with its branch by the orphan purge and the archive prune |
| `fork` | `id`, `tip`, `fork_point`, `length`, `sealed_tip` | One row per abandoned fork (section 6.6) |
| `chain_output` | `chain`, `slot`, `height`, `tx`, `idx` (the key), `kind`, `tx_kind`, `balance`, `frozen`, `branch_height`, `origin_slot`, `inflation`, `branch_bonus`, `seq_name`, `seq_min_fee`, `seq_asked_bonus`, `seq_margin`, `dlg_target`, `dlg_master`, `dlg_cut`, `dlg_state`, `dlg_frozen_epoch` | Every chain output of the canonical history with the values it carries: kind (sequencer, foundry, delegation, mine, other), balance, frozen coverage, height (the transition counter), branch height, origin slot, cumulative chain inflation and branch bonus, a sequencer's name, minimum fee, asked bonus and margin, a delegation's target, master, cut and freeze state. The key orders one chain's outputs in its own time, the height ordering those of one slot; an index on `slot` serves queries across chains |
| `missing` | `tx`, `referenced_by`, `first_needed`, `tried` | Retry bookkeeping for placeholder rows |
| `library` | `upgrade_index`, `activation_slot`, `hash`, `json` | Section 7.1 |
| `meta` | key, value | Ledger identity, starting branch, canonical tip, schema version |

### 8.2 Size estimate

Measured on the network over one day in November 2026: about 50 transactions stored per second, about 32 confirmed, 682 bytes per transaction on average, 3.7 inputs plus endorsements per transaction. The network is already at the low end of the 50-100 TPS range.

Per kept transaction, as rough estimates to be checked by a prototype:

| Part | Bytes |
|------|-------|
| raw bytes in `tx_bytes`, with page fill | ~800 |
| `tx` row and its indexes | ~150 |
| inputs and endorsements (3.7 edges, row plus index) | ~200 |
| outputs (~2.5, row plus account and chain indexes) | ~300 |
| **total** | **~1.5 KB** |

With 32-byte txids in every edge instead of integer ids, the total is about 2.3 KB. SQLite's own overhead on the blobs is small (a few bytes of record header and a 2-byte cell pointer per row, plus unused page space); what costs is the indexes, and they are what the queries need.

| Kept TPS | Transactions per day | Raw bytes per day | Database per day | Database per year |
|----------|----------------------|-------------------|------------------|-------------------|
| 32 (today) | 2.8 M | 1.9 GB | ~4 GB | ~1.5 TB |
| 50 | 4.3 M | 2.9 GB | ~6.5 GB | ~2.4 TB |
| 100 | 8.6 M | 5.9 GB | ~13 GB | ~4.7 TB |

Check against real history (November 2026): the txstore of a node running since genesis held 71 GB after about 35 days, about 2 GB a day, below the 2.9 GB a day of raw bytes the load above would give, as expected since the load was lower earlier. For the dagstore: about two thirds of it is kept (32 of 50 transactions), so about 45 GB of raw bytes, about 85 GB with the tables and indexes above. That whole history fits a single SQLite file comfortably.

Only kept transactions count: the orphans (today about a third of what is stored) are purged. Writes are no problem at these rates: 100 TPS is about 1,500 rows a second, which SQLite does easily in batched transactions.

#### 8.2.1 Measured

The offline import prototype (`cmd/dagstore-import`) loaded the txstore of an access node of the November 2026 network: 10.1 M transactions, 6.75 GB of raw bytes, 11,977 slots (about 1.4 days, before library upgrade 7), an unbroken canonical lineage over all of them, 1.03 M branches.

- **Kept:** 9.49 M transactions, 94% of what was stored; 5.78 M of them are in a canonical cone, 3.71 M (39% of the kept, 2.66 GB of raw bytes) only in the cone of some losing branch. Only 6% were orphans.
- **What was kept:** 8.45 M sequencer transactions, 1.03 M branches, 11 k mining transits, 5 k others. 1.11 inputs, 1.92 endorsements and 1.11 outputs per kept transaction on average.
- **Size:** 10.8 GB, **1,142 bytes per kept transaction**, against the estimate of about 1.5 KB:

| Part | Bytes per kept transaction |
|------|----------------------------|
| raw bytes in `tx_bytes` (671 of payload, 16% of its pages unused) | 849 |
| `tx` row and txid index | 118 |
| inputs and endorsements, rows and indexes | 97 |
| outputs, rows and account and chain indexes | 52 |
| sequencer index | 16 |
| branch and fork tables | 9 |

  Edges and outputs cost far less than estimated, because nearly every transaction is a sequencer milestone with few outputs. The raw bytes are the size. The node's own Badger txstore held all 10.1 M transactions in 4.8 GB on disk, compressed, against the 10.8 GB here.
- **Compressed (built).** Each row of `tx_bytes` is compressed on its own, since every read is of one transaction, with a zstd dictionary (112 KB, level "better") trained on the store's own first 30,000 transactions. A row names its dictionary (column `dict`, NULL when raw; table `zdict`), and a dictionary is never deleted, so a later one can be trained without touching older rows. A new database stores raw until it holds 30,000 transactions. It then trains once and recompresses them in the same SQL transaction: about 5 s, or 18 s for a backlog of 420,000 rows, since training takes at most the first 30,000. On 50,000 transactions spread over the same history, trained on the first tenth: no dictionary leaves 79% of the bytes, 32 KB 56.5%, 112 KB 55%, level "best" 54.5% at 50 times the encoding time. Encoding takes about 27 µs and decoding under 1 µs a transaction. The same import with compression: **7.15 GB, 753 bytes per kept transaction** (−34%), `tx_bytes` 459 B instead of 849, at 5,572 kept transactions a second. Content identical: same kept, confirmed and missing counts, `/export` byte-equal over 100 and 500 slots, and `/tx` equal except the importer's internal fork ids. The replay tests decode every stored row and compare it with the txstore. Schema version 3; a version 2 database is not migrated: imported again.
- **Rate:** at the load of that period, 6.7 M kept transactions a day, about 7.6 GB a day, about 2.8 TB a year; with canonical cones only, about 4.6 GB a day.
- **Checks:** every one of the 9.49 M signatures verified with the plain ed25519 check over the txid (section 5.3); no parse failure, no txid mismatch. 123 producers were missing, all in losing branches' cones: every canonical branch sealed, 105 losing branches did not.
- **Speed:** the cone walk ran at about 5,100 kept transactions a second on one core (31 minutes), with 10 GB of memory, most of it the in-memory map from txid to row id.

**One file for now (decided).** Today's history is about 85 GB; at 50 TPS the file grows by about 2.4 TB a year, so one file serves for many months.

**It can be pruned and split later, if two things are set from day one:**

- `PRAGMA auto_vacuum = INCREMENTAL` when the database is created (it cannot be switched on later without a full rewrite). SQLite does not shrink a file after `DELETE`: freed pages are only reused by later inserts. With incremental auto-vacuum, `PRAGMA incremental_vacuum` returns freed pages to the file system a batch at a time, while the store runs. Without it, the only way to shrink is a full `VACUUM`, which rewrites the whole file and needs as much free disk again.
- Raw bytes in their own table (`tx_bytes`), keyed by the stable integer id.

**Pruning** is then the archive export of section 8.3 followed by deleting the range, oldest first, and an incremental vacuum. All the large indexes are time-ordered, so a range of old slots occupies a contiguous part of each and its pages are freed together.

**Splitting** is a migration of `tx_bytes` (most of the size) into per-period files: `ATTACH` a new file, copy a slot range of `tx_bytes` into it, delete it from the main file, incremental vacuum. The ids do not change, so no other table is touched; readers look up bytes in the main file, then in the attached ones.

The one thing that does not split well is the account index, written all over the file. If the hot window must hold several TB, a server database (PostgreSQL) is the alternative; nothing in the design above depends on SQLite in particular.

### 8.2.2 Schema 4: the canonical history only, chain outputs

Schema 4 holds only the canonical history (section 6.5) and adds `chain_output` and `branch.competitors` (section 8.1). The chain queries (section 11) take `from_slot` and `to_slot`, both optional: `to_slot` defaults to the newest output concerned, `from_slot` to 999 slots before it; a chain normally has one output a slot, a sequencer several. A database of an earlier schema is not migrated: the dagstore refuses it at start, and a store is synced again from an empty database (decided 2026-12-04).

Measured on the same history as section 8.2.1, imported canonical-only: 5,782,666 transactions kept, all confirmed, against 9,490,128 with every cone; 1,013,871 losing branches counted, none stored; no missing record (the 123 of the full import were all in losing cones); 4.82 GB instead of 7.15, 833 bytes per kept transaction with `chain_output` and its index; the import walk 15 minutes instead of 28. `chain_output` holds 5,780,877 rows: 5,766,698 sequencer outputs, 10,767 of the mine chain, 3,412 delegations. A live replay of 380 slots matches the import in canonical lineage, confirmations, kept transactions and every `chain_output` row with its values (85,343 rows over 180 slots).

### 8.2.3 Schema 5: per-slot values on the branch row

Schema 5 adds to the branch row the stem's oracle data (frozen coverage, confirmed transactions, sequencer transactions, distinct sequencers) and the coverage delta of the branch's sequencer output (section 8.1), so per-slot statistics read one row per slot instead of scanning the slot's transactions. A schema 4 database is brought to 5 in place by `dagstore-migrate`, with the dagstore stopped: it adds the columns, fills them by parsing again every branch whose bytes are stored, and sets the schema version last, so an interrupted run is run again; a branch whose bytes arrive later is filled by the live sync (decided 2026-12-06).

### 8.2.4 Oracle data (v0.1.6)

From proxima v1.9.4 a node that attaches a branch carrying a committed oracle table pushes `(branch txid, oracle data)` to its dagstores as pull-protocol message type 6, after the branch's bytes, which it pushes before attaching. The dagstore checks the bytes against the commitment in element 5 of the branch's stem (`DAGDeltaData`) and stores them in `branch_oracle`; data that arrives before the branch's bytes waits in memory, at most 1,000 pairs for at most 10 minutes, and is retried every step. Data that does not match, or a branch with no commitment or committing to no oracle data, is dropped and counted (`oracle_mismatch` in `/status`) and the feeder logged. Stored data is passed on to the dagstores this one feeds, and a dagstore answers another's pull (message type 5) from the table, never when it has no row. The table is created at open in an existing database of schema 5, so no migration is needed.

A dagstore built against a proxima before v1.9.4 closes a feeder's pull stream on message types 5 and 6, so it must be upgraded before the nodes push oracle data. Not built yet (proxima `kb/oracle_data.md`, section 8): pulling oracle data for the history walk and for branches whose data did not arrive by push, resolving the table's 8-byte sequencer prefixes from the `chain` dictionary, an index of the values by key and sequencer, and API calls.

### 8.3 Pruning to the archive

Below a configured slot, the dagstore exports a sealed range into an archive segment: raw bytes in slot order, zstd-compressed (ratio to be measured; signatures, keys and hashes do not compress, repeated bytecode does), with a manifest (slot range, first and last branch, count, a hash over the sorted txids, the lost records of the range). Then it deletes the range and moves the starting branch up. A reference to a pruned transaction resolves to "pruned, archive segment X". A segment can be imported into any dagstore; this is also how a new dagstore starts without pulling the whole history.

**Built** (package `archive`, command `dagstore-archive`, segment import in `live`). A segment is two files:

- `segment-<from>-<to>.zst` holds the stored transactions of the range in txid order, each as a 4-byte big-endian length and its bytes (the `/export` format), in one zstd stream;
- `segment-<from>-<to>.json` is the manifest: the slot range, the genesis library hash, the count and raw bytes, the file's SHA-256, a SHA-256 over the txids in order, the canonical branch of every slot, and the lost records.

The commands:

- **`export`** refuses a range that is not final: an unsealed branch in it, a transaction in it still pending a pull, or no sealed canonical branch above it. It reads beside a running dagstore.
- **`verify`** parses every record with the store's libraries and checks the order, the slot range, both hashes and the count.
- **`prune`** needs the database to itself. Every process that opens a database holds a shared lock on `<db>.lock`; pruning takes it exclusive and fails while anything else has the file open. It verifies the segment again, checks that the database stores exactly the segment's transactions in the range and that the range begins at the starting branch, then works in one SQL transaction:
  - the range's bytes, edges, outputs, gap records, branches and the forks ending in it are deleted;
  - a transaction still referenced from above (an input, endorsement, baseline, branch predecessor or fork row) stays as a `pruned` placeholder, so that no edge dangles; the rest is deleted;
  - the oldest canonical branch above the range becomes the starting branch, and the segment is recorded in `meta`.

  An incremental vacuum then returns the pages.
- **`import`** feeds a segment through the live intake, walk and sealing, slot by slot. The manifest's canonical branch of each slot stands in for the feeders' LRB, at depth 0, since the lineage is given. The branch table, confirmations, forks and seals are built, not copied. It starts a new database, its libraries fetched with proof (`-library_api`) or copied from another database (`-libraries_from`), or it appends to a database whose canonical tip the segment continues. Nothing is pulled; what the source declared lost is lost.

`/tx` of a pruned transaction, whether a placeholder or deleted, names its segment, and `/stats`, the dashboard and `dagstore_archive_segments` list the segments. A branch whose predecessor is pruned counts its predecessor as sealed, as the starting branch does.

**The cut is at a slot.** A transaction in the pruned range that was first included by a canonical branch above it leaves with its range. It is in the segment, and the pruned database keeps it only as a placeholder without its confirmation. Importing the segments in order restores it.

Checked by `live/TestArchiveRoundTrip` on the imported history of section 8.2.1:

| Step | Result |
|------|--------|
| Export 1,000 slots | 753,538 transactions, 496 MB raw in a 123 MB segment (24.7%, the stream compressing far better than single rows), 5 s |
| Import into a new database | 2 min 45 s; equal to the source in canonical lineage, the confirmations of all 1,000 canonical branches, kept transactions (592,948 away from the segment's end) and sealed branches (74,357) |
| Prune the source | 28 s; no dangling edge, 4,843 placeholders kept; the file shrank from 7.15 to 6.59 GB |
| Export the next 500 slots from the pruned source and append them to the imported database | equal to the source in canonical lineage, confirmations, kept transactions and seals |

The test also found that the offline importer left its branches unwalked and wrote no `waiting` rows for its gaps, so a live process could not take over its database; it now writes both.


## 9. Constants (initial proposals)

| Name | Value | Why |
|------|-------|-----|
| `CanonicalDepthSlots` | 120 (about 20 min), never below 64 | A lineage is canonical only from this depth behind the LRB; split slots settle within a few slots. Tune on measurements ([`kb/research/split_slots.md`](https://github.com/lunfardo314/proxima/blob/develop/kb/research/split_slots.md)) |
| `OrphanPurgeSlots` | 360 (about 1 h) | Intake size against re-pulls of transactions included later; no node policy bounds that delay, and a purged transaction included later is pulled again (section 6.5) |
| `HeartbeatPeriod` | 30 s | As asked |
| `BranchListMaxSlots` | 150 | One `PullBranchList` request: at the 86 branches a slot measured before library upgrade 7 (section 8.2.1), about 12,900 entries, 13 reply messages of up to 1,023 entries (64 KB) |
| `PullTimeout` | 5 s | A feeder answers in well under a second; silence means it does not have it |
| `HistoryPullsPerSecond` / `PullsPerSecondPerFeeder` | 20 / 5 | Far below the 500/s per-stream server limit |
| `BroadPullPerSecond` | 1 | Every peer pays for a broad pull |
| `SourcePullsPerSecond` | 200 | History pulls from a dagstore feeder; a source is built to serve history, the nodes are not. With the history stream, only for what a stream did not deliver |
| `HistoryStreamSlots` | 500 | One history stream request (section 5.4); at the 270 kept transactions a slot of 2026-12-10, about 135,000 transactions, 90 MB |
| `MissingRetryRounds` / `MissingRetryInterval` | 3 / 10 min | Covers a feeder restart |
| node `txstore.keep_slots` | 17480, min 8740 | Section 7.2 |

## 10. Changes in the proxima repository

Small, behind config, inactive unless a dagstore is declared. No ledger change, no hardfork.

1. **peering:** `peering.dagstores` (node) and `peering.feeders` (dagstore) config and the role flag on a peer, set also for any peer whose heartbeat says dagstore, which then gets no gossip; `PushTxBytesToDAGStores`; trusted dagstores left out of `GossipTxBytesToPeers`; `PullTransactionFromPeer(id, txid)`; the heartbeat protocol (sender and handler hook); old-txid pull routing; a hook for the gossip handler to drop messages from non-feeders before parsing.
2. **txinput_queue:** the one-line push after `MustPersistTxBytes`; export `inGate` (generic, self-contained in `ingate.go`).
3. **ledger/transaction** or **ledger/base:** a plain Go signature check, `ed25519.Verify` of the signature data over the txid with an exact-length check, if none is exported yet.
4. **txstore:** the cone walker carved out of [`proxi/db_cmd/txstore/audit.go`](https://github.com/lunfardo314/proxima/blob/develop/proxi/db_cmd/txstore/audit.go) into a package, `audit` rewritten on it; prefix delete of a slot in `SimpleTxBytesStore`.
5. **node:** `txstore_purger` module behind `txstore.purge` (default false) and a declared trusted dagstore; `txstore.keep_slots`; the txstore split into day stores, whole stores below the floor deleted (section 7.2). Metrics `proxima_txstore_purge_floor` and `proxima_txstore_slots_purged`.
6. **ledger:** a library initialiser from the ledger identity and `ledger.Upgrades`, without a state store.
7. **api/dag_explorer:** nothing to change. It already takes an interface, `TxStore` (lookup by txid and iteration by key prefix), which the dagstore implements over SQLite (section 11.2).
8. **peering:** the `PullLRB` and `PullBranchList` request types and their replies (the `PullLRB` reply also carries the feeder's oldest txstore slot and purge floor, for the dashboard, section 11.1), answered only to trusted dagstores (section 6.2.1); the branch list over the txstore only on a node. The request handlers sit behind an interface, so a dagstore acting as source answers them from its database (section 5.4); the push side is the same `PushTxBytesToDAGStores`.
9. **proxi:** `proxi dagstore status|tx|branches|missing|export`, a client of the dagstore API over HTTP only (profile key or flag `dagstore.url`, default `http://127.0.0.1:8090`), so proxima does not import the dagstore.

`peering.New` needs an environment satisfying `global.NodeGlobal`; the dagstore provides it with `proxima/global`, as the node does. `forward_sync` is not touched.

## 11. Query API

REST, JSON, read-only, on its own port, paged by cursor, with per-request limits:

| Endpoint | Returns |
|----------|---------|
| `/status` | starting branch, newest sealed canonical branch, canonical tip, forks longer than 1, intake size, pending and lost counts, feeders alive, history walker position |
| `/tx/{txid}` | raw, parsed, decompiled; state, kept, confirming branch; for each output, who consumed it |
| `/output/{oid}` | producer, consumer(s), parsed output |
| `/slot/{n}`, `/range?from_slot&to_slot&kind&status` | transactions in a range |
| `/branches?from_slot&to_slot&canonical` | branches with coverage, supply, canonical number or fork, any slot range; canonical only, non-canonical only, or all |
| `/forks?from_slot&to_slot&min_length` | fork tips with fork point and length; `min_length=2` lists real forks only |
| `/past_cone/{txid}?depth&limit`, `/future_cone/{txid}?...` | traversals |
| `/account/{holder}` | outputs produced and consumed by an account over time |
| `/chain/{chainID}?from_slot&to_slot` | the chain's outputs along the canonical history, in its own time order, each with the values `chain_output` holds and what consumed it |
| `/chain_outputs?from_slot&to_slot&kind` | the outputs of every chain over a slot range, optionally of one kind |
| `/chains?kind&active_from_slot` | every chain with its kind, first and last slot and newest output |
| `/confirmed_in/{branch}` | transactions whose confirming branch is this one |
| `/missing?state` | missing and lost records |
| `/export?from_slot&to_slot` | raw bytes in slot order, streamed, for another dagstore and for analysers |

Clients: ledger and DAG explorers, history analysers, `proxi`. The dagviz endpoints of [`api/dag_explorer`](https://github.com/lunfardo314/proxima/tree/develop/api/dag_explorer) are served on top.

### 11.1 Web dashboard

The dagstore serves a web dashboard on the API port, so an operator can see at a glance how far the sync is, whether the store is healthy and how fast it is moving. One page in the dagstore binary, read-only, no external dependencies, refreshing itself from `/status` and a `/stats` endpoint with the counters below. The same numbers are exported as Prometheus metrics (section 12). The DAG itself is browsed with the [`api/dag_explorer`](https://github.com/lunfardo314/proxima/tree/develop/api/dag_explorer) pages served beside it.

| Panel | Shows |
|-------|-------|
| **Sync progress** | Branch table fetch: slots covered of the whole range. History walker: its slot against the canonical tip, percent of slots done, speed in slots per minute, estimated time to the present |
| **Where the store stands** | Starting branch, newest sealed canonical branch, canonical tip, the feeders' LRB, and the lag of each behind the current slot; branches stored, forks (length 1 and longer) |
| **Feeders and replicas** | Per feeder: alive, kind (node or dagstore), pushes per second, pulls served, timeouts, last contact, and how far back its txstore reaches and its purge floor; replicas fed by this dagstore |
| **Intake and pulls** | Pushes per second, copies dropped as duplicates, intake size, pulls per second against the configured budgets, timeouts, broad pulls |
| **Gaps** | Missing records pending and lost, the oldest pending, branches sealed with gaps |
| **Database** | File size and growth per day, size per table, free pages awaiting incremental vacuum, disk free, archive segments and the starting branch they moved to |
| **Libraries** | Upgrades known, fetched with proof, checked against the build; the alarm when a transaction version unknown to the build has stopped the sync |
| **Main parameters** | The configuration in force: `CanonicalDepthSlots`, `OrphanPurgeSlots`, pull budgets and timeouts, `BranchListMaxSlots`, feeder and trusted-peer lists |

How far back a feeder's txstore reaches and its purge floor come from the feeder itself, added to the `PullLRB` reply (section 10).

### 11.2 Built

`cmd/dagstore` serves a database read-only, as the offline importer leaves it: the endpoints of the table above at the paths given there, the dashboard at `/`, and the explorer of `api/dag_explorer` at `/dag_explorer`, unchanged, over an adapter of its `TxStore` interface. What the table does not say:

- **Bounds.** Every list is paged: `limit` (default 100, at most 1,000) and `after`, the `next` value of the previous page. A slot range covers at most 1,000 slots, a cone at most 10,000 vertices, and the queries of one request stop after 15 s. `/export` alone is unbounded and untimed: it is meant for bulk transfer.
- **`/range`** filters by `kind` (`plain`, `sequencer`, `branch`, `mining`) and `status` (a state, `confirmed`, or `unconfirmed`: stored but on no canonical cone). Rows are in txid order, which is time order.
- **`/forks`** over the whole store, without a slot range, needs `min_length` of at least 2: forks of length 1 are about one per sequencer per slot.
- **`/future_cone`** follows inputs and endorsements but not baselines, which have no reverse index: a transaction linked to the walk only by its baseline is missed. An index on `tx(baseline)` would close it, if needed.
- **`/confirmed_in`** needs no index on `confirming_branch`: everything a branch newly confirms is reached from the branch through transactions it newly confirms, so it walks the cone through those only. Checked against a full scan of `tx` on two branches.
- **`/account`** and **`/chain`** list outputs in store order, close to time order. `/account` takes the holder in hex or in the form `proxi` prints, `addressED25519(0x…)`.
- **`/export`** writes each transaction as a 4-byte big-endian length followed by its bytes, in txid order.
- **`/status`** is cheap; **`/stats`** is a snapshot of the small tables (branches, gaps, forks, chains, libraries, parameters), recomputed every 10 minutes in under a second, with the transaction counts by state and kind from an hourly pass over the transaction table in ranges of 500,000 rows, each a short read. No snapshot holds a read open for long: while one is, SQLite cannot fold the WAL back into the database, and a scan of the whole history once let it grow to 176 GB. The live loop truncates the WAL once a minute when it passes 1 GB and warns when a reader blocks it. **`/tables`** lists the tables and indexes with their last measured size; **`/table_size/{name}`** measures one on request with the per-page form of `dbstat`, which a 2-minute deadline can interrupt (the aggregate form walks a whole table in one step and once held a read for five hours), at most one measurement every 10 minutes, the results kept in `<db>.table_sizes.json` beside the database and served from there.
- **`/library/{slot}`** serves the ledger library activated at that slot as JSON, the stored one or else this build's. The dashboard's ledger upgrades table shows each activation slot's start in UTC and a viewer of each library as formatted JSON, its functions new or changed since the previous library marked and the ones it dropped listed.
- **Libraries** come from the database's own `library` table (section 7.1), which the importer now fills, and are checked at start against the libraries this build makes for each upgrade; the dashboard shows the result and an alarm on a difference.
- **Printing a transaction** (`/tx`) uses proxima's printers, which read what partial-context validation sets up, so it runs there, with the library of the transaction's slot. It is display only: nothing stored or sealed depends on it, and a failure is shown beside the text.
- **The dashboard** shows the panels of section 11.1 from `/status` and `/stats`. The sync, feeder and intake panels say "not running" until the live modules exist.

**Chain queries.** `/chain/{chainID}` reads one chain's outputs from `chain_output`'s key, in the chain's own order (slot, then height), each with every value of section 8.1 and the transactions that consumed it; `from_slot` and `to_slot` default to the chain's newest output and 999 slots before it, and a page holds at most 1,000 rows, the `next` cursor continuing within the range. `/chain_outputs` reads the slot index across chains, optionally of one kind. `/chains` lists the chains in the order first seen, each with the kind, slot and values of its newest output and its first slot, one key lookup each, filtered by `kind` and `active_from_slot`. `/output/{oid}` adds the chain values of a chain output. On the canonical-only import: 1,000 outputs of one sequencer in 50 ms.

On the imported database (9.5 M transactions, 10.8 GB): lookups by txid, output, account, chain, slot and branch answer in about 1 ms; a 1,000-slot range with a filter that matches nothing in 0.3 s; a past cone of 10,000 vertices in 0.5 s; the 512 transactions one branch confirms in 30 ms.

## 12. Rollout

1. Proxima release with section 10; nodes declare nothing yet, behaviour unchanged.
2. Start the dagstores with the chosen nodes as feeders; the nodes still declare nothing, so they push nothing and delete nothing. The dagstores fetch the branch table from the feeders' txstore and walk history from genesis, pulling from feeders at the history pace.
3. Declare the dagstores on the nodes (`peering.dagstores`): pushes start. Purging starts with it, trailing the sealed tip by `keep_slots`. Watch the long-running nodes' txstore size fall and `outMsgDropped` on the feeders.
4. When both dagstores are sealed near the present, every node holds about two days of history.
5. Declare the two dagstores as feeders of each other: from then on each is a replica of the other (section 5.4). A further replica, for example for a public explorer, starts from either of them without loading the nodes.

Metrics on the dagstore: intake rate, copies per feeder, history walker slot, sealed canonical lag, branches and forks stored, missing pending / lost, pulls per feeder, timeouts, broad pulls, DB size. On the node: purge floor, slots purged, txstore size after GC.

**Built.** `/metrics` on the API port, Prometheus text, every name prefixed `dagstore_`. The values are read at scrape time off the same views as `/status` and `/stats`, so they never disagree with the dashboard, and the whole-table ones are as old as the latest stats snapshot (`dagstore_stats_age_seconds`):

- **Where the store stands:** `slot` and `lag_slots` by `point` (`starting`, `sealed_canonical`, `canonical_tip`, `feeders_lrb`, `walker`), `current_slot`, `alarms`.
- **Live process** (live mode only): counters since start `pushed_total`, `pulled_in_total`, `duplicates_total`, `pulls_sent_total`, `lost_total`, `sig_failed_total` and the rest of `/status`'s; gauges `feeders`, `feeders_alive`, `intake_queue`, `pending_pulls`, `branch_fetch_slot`; per `feeder` (its peer ID) `feeder_alive`, `feeder_lrb_slot`, `feeder_oldest_slot`, `feeder_purge_floor` and the counters `feeder_pushes_total`, `feeder_pulled_in_total`, `feeder_pulls_sent_total`, `feeder_timeouts_total`. Copies per feeder are its pushes against `stored_total`.
- **From the stats snapshot:** `tx` and `tx_bytes` by `state`, `tx_confirmed`, `branches` by `set`, `forks` by `length`, `missing` by `state`, `db_bytes` by `part` (`file`, `wal`, `free_pages`), `disk_free_bytes`, `bytes_per_stored_tx`, `history_days`, `stats_seconds`.
- Beside them the Go runtime's and the process's metrics and, in live mode, the `proxima_peering_*` metrics of the peering the dagstore runs.

Broad pulls have no metric, since they are not built.

## 13. Open questions

**Decided 2026-12-04: only the canonical history is kept** (section 6.5). Losing branches are counted on the canonical branch of their slot; branches of abandoned forks keep their own transactions, not their cones.

Decided on 2026-11-22:

- role advertisement through the heartbeat (section 5.1);
- one trusted announcement is enough before a node deletes (section 7.2);
- only the canonical history kept, losing branches counted on the canonical branch of their slot, abandoned forks kept as they were (sections 6.5, 6.6; 2026-12-04, replacing "every branch kept and sealed");
- libraries fetched with their proof and checked against the build; a dagstore not upgraded stops at the first transaction version it does not know, and nodes keep everything meanwhile (section 7.1);
- one SQLite file, created with incremental auto-vacuum so it can be pruned and split later (section 8.2); the prototype loading real history is the first implementation milestone;
- tip and branch table over peering only, no node API; a lineage is canonical only from `CanonicalDepthSlots`, at least 64, behind the LRB (section 6.2).

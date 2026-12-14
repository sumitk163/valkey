# Design Document: Identifying Exact AOF Positions via `data_offset`

> **Status: Work in Progress (Early Proposal)**
>
> This design is an early brainstorming proposal for discussion with the Valkey
> community. Details are not yet finalized and no implementation PR has been
> submitted.
>
> **Open Questions:**
> 1. Should Valkey pursue mid-AOF seeking / AOF-backed partial resynchronization
>    incrementally on top of `#HDR:v1`, or defer this capability to a longer-term
>    unified WAL / LSN architecture?
> 2. Should `data_offset` / `data_crc64` persistence be gated behind a dedicated
>    configuration option, or tied to `aof-replication-offsets` (#5425)?
> 3. What should the exact capability and handshake names be (`data-offset-v1`,
>    `+AOFPSYNC`, `$AOFCUT`)?
> 4. Should the AOF locator (`aofLocateDataOffset`) and the framed AOF-backed
>    PSYNC consumer be introduced in separate staged PRs?

---

## 1. High-Level Overview

Valkey maintains two independent append-only representations of write traffic:

1. **The replication stream** (in-memory `repl_backlog`, indexed by `reploff`).
2. **The Append-Only File (AOF)** (on-disk base + incremental files, indexed by
   file byte offsets).

PR #5425 records `(replid, reploff)` in `#HDR:v1` AOF flush headers so that a
restarted node can restore its replication position at the tail of the AOF.
However, `reploff` cannot be used to seek into the **middle** of an AOF file —
for example, to serve an **AOF-backed partial resynchronization** after the
in-memory `repl_backlog` has evicted older entries, or to reconcile in-memory
state against an AOF on disk.

### Why `reploff` Cannot Map to an AOF Position

`reploff` counts every byte sent over the replication wire, whereas the AOF
contains only durable data commands plus its own annotations:

| Stream Element | Replication Stream (`reploff`) | AOF File |
|---|---|---|
| Data commands (`SET`, `DEL`, `HSET`, `XADD`, ...) | Included | Included (identical RESP bytes) |
| Control & Pub/Sub (`PING`, `REPLCONF GETACK`, standalone `PUBLISH`/`SPUBLISH`, `CLUSTER SETSLOT/FAILOVER`) | Included | Omitted |
| `SELECT <db>` | Emitted when replication DB changes | Emitted when AOF DB changes (diverges on cross-DB `PUBLISH` or rewrites) |
| `MULTI` / `EXEC` | Emitted for multi-op replication batches | May differ when a `MULTI` mixes data commands and `PUBLISH` |
| AOF annotations (`#HDR:v1`, `#TS:`, `#CRC:`) | Omitted | Included |

Because a single `#HDR:v1` flush block can batch many commands (up to 2 seconds
under `appendfsync everysec`), two issues prevent using `reploff` directly:

1. **Non-invertible inside a flush block:** Given a `reploff` strictly between
   two flush headers where control commands or `SELECT`s occurred, recovering
   the exact command boundary inside the AOF is impossible without per-command
   indexing.
2. **Unsafe to replay stripped AOF bytes under legacy `PSYNC2`:** Streaming AOF
   bytes omits historical control commands (and can even be *longer* than the
   `reploff` delta if the AOF emits an extra `SELECT`). Even rebasing `reploff`
   up front via `+CONTINUE <replid> <synthetic_offset>` is unsafe: if a replica
   disconnects mid-transfer, it holds a fabricated `(replid, reploff)` that does
   not match the primary's real byte stream and can match `repl_backlog` at the
   wrong command boundary on reconnect.

### Goal

Introduce a canonical 64-bit **`data_offset`** paired with a running 64-bit
**`data_crc64`** that primaries, replicas, RDB snapshots, and AOF `#HDR:v1`
headers all agree on, enabling:

- Exact, fail-closed mapping from `(replid, data_offset, data_crc64)` to
  `(AOF file, byte_offset, dbid)`.
- **Zero wire-format changes** to the live shared replication stream
  (`server.repl_buffer_blocks`), preserving rolling upgrades, replication
  compression, IO threads, and chained replicas.
- A safe framed catch-up protocol (`+AOFPSYNC`) for AOF-backed partial resync.

---

## 2. Key Design Elements

### 2.1 Canonical `data_offset` and `data_crc64`

Alongside `reploff`, primaries and replicas maintain:

- **`data_offset` (`int64_t`):** Cumulative canonical RESP byte length
  (`*<argc>\r\n$<len>\r\n<arg>\r\n...`) of replicated data commands committed at
  transaction boundaries.
- **`data_crc64` (`uint64_t`):** Running Jones-polynomial CRC64 chained over
  those exact same canonical RESP bytes.

`catAppendOnlyGenericCommand()` (`src/aof.c`) and `replicationFeedReplicas()`
(`src/replication.c`) already serialize commands into byte-identical RESP, and
`parseMultibulk()` (`src/networking.c`) computes the exact same length on
replicas.

**Excluded (0 bytes, leaves `data_crc64` unchanged):**
1. `SELECT <db>` — emitted independently by AOF and replication.
2. `MULTI` / `EXEC` / `DISCARD` — omitted because mixed transactions (such as
   `MULTI; SET a 1; PUBLISH ch m; EXEC`) can wrap differently on primary AOF vs.
   replica AOF. Data bytes inside `MULTI` are accumulated and committed
   **atomically on `EXEC`**, so `data_offset` never lands inside a transaction.
3. AOF annotations (`#HDR:v1`, `#TS:`, `#CRC:`).
4. Replication-only control commands (`PING`, `REPLCONF`, `PUBLISH`, `SPUBLISH`,
   `CLUSTER SETSLOT`, `CLUSTER FAILOVER`, and non-persisted `CLUSTER SYNCSLOTS`
   control subcommands).

**Example:**

| Step | Event | Primary `reploff` | Primary `data_offset` | Replica `data_offset` | AOF `data_offset` |
|---|---|---:|---:|---:|---:|
| Start | Initial state | 1000 | 500 | 500 | 500 |
| 1 | `SELECT 2` (18 B, repl only) | 1018 | 500 | 500 | 500 |
| 2 | `SET a 1` (29 B) | 1047 | **529** | **529** | **529** |
| 3 | `PING` (14 B) | 1061 | 529 | 529 | 529 |
| 4 | `PUBLISH ch x` (31 B) | 1092 | 529 | 529 | 529 |
| 5 | `DEL a` (20 B) | 1112 | **549** | **549** | **549** |

Even if steps 2 and 5 are flushed together in a single AOF `#HDR:v1` block
ending at `dataoff:549`, a replica that disconnected after step 2 presents
`(replid, 529, C_529)`, and scanning that single block recovers the exact byte
offset of `DEL a` and `dbid = 2`.

### 2.2 Frozen Versioned Command Classification & Fail-Closed Safety

Because all replicas share `server.repl_buffer_blocks`, this design makes **no
inline changes** to the live replication stream. Instead, classification and
safety rely on three layered mechanisms:

1. **Frozen versioned capability (`REPLCONF capa data-offset-v1`):**
   - Binds an immutable non-data command set matched by `cmd->proc` and
     canonical subcommand names (safe under `rename-command`).
   - Any future Valkey release that introduces a new replication-only control
     command defines `data-offset-v2` and raises a persisted
     `min_valid_data_offset_version` high-water mark as soon as a v2-only
     control command is emitted. Nodes implementing only `v1` reject any state
     with `ver > 1`.
2. **End-to-end 64-bit `data_crc64` verification:**
   - Every lookup verifies `cur_data_crc == target_data_crc`. Even on an
     AOF-less replica (`appendonly no`) during a rolling upgrade, any unexpected
     drift fails closed to a full sync with probability $1 - 2^{-64}$ rather
     than silently landing on a wrong command boundary.
3. **O(1) wire-vs-AOF self-check on AOF-enabled replicas:**
   - Replicas with AOF enabled verify `(wire_data_bytes, wire_data_crc)` against
     `(aof_cmd_bytes, aof_cmd_crc)` written to `server.aof_buf` per command /
     `EXEC`, suspending offsets immediately on any mismatch.

### 2.3 Exact AOF Position Lookup Algorithm

Base metadata `(base_dataoff, base_datacrc, base_dbid, base_dataoff_valid)` is
cached in memory in `aofManifest->base_aof_info` whenever a base file is created
or loaded, avoiding main-thread reads of multi-GB, compressed (`VCS`), or
forkless tail-AUX RDB bases at lookup time.

```mermaid
flowchart TD
    Q["Lookup: (replid, target_D, target_CRC)"] --> V["1. Validate replid/replid2, ver <= v1, not suspended, base_dataoff_valid"]
    V --> B{"target_D < base_D?"}
    B -- "Yes" --> F["Reject (predates BGREWRITEAOF -> full sync)"]
    B -- "No" --> S["2. Walk INCR files: fseeko() skip #HDR:v1 blocks while hdr.dataoff < target_D"]
    S --> P["3. Parse single block where hdr.dataoff >= target_D (track cur_db, MULTI/EXEC, crc64)"]
    P --> C{"Outside MULTI & cur_D == target_D & cur_CRC == target_CRC?"}
    C -- "Yes" --> OK["Return (incr_file, exact_byte_offset, cur_db)"]
    C -- "No" --> F2["Reject (CRC mismatch or mid-MULTI -> full sync)"]
```

Non-matching flush blocks are skipped with `fseeko(fp, hdr.len, SEEK_CUR)`; full
RESP parsing occurs on **at most one flush block**. After matching outside
`MULTI`, any trailing empty `MULTI; EXEC` wrapper is skipped while preserving
the exact `cur_db`.

### 2.4 Framed AOF-Backed PSYNC Consumer (`+AOFPSYNC`)

To prevent forged `(replid, reploff)` states on mid-transfer disconnects, an
AOF-backed partial resync uses a framed catch-up phase modeled on diskless
`$EOF` RDB transfers:

```mermaid
sequenceDiagram
    participant R as Replica (capa data-offset-v1)
    participant P as Primary (with AOF)

    R->>P: PSYNC <replid> <reploff> DATAOFF <D> <CRC>
    Note over P: reploff evicted; locate (file, pos, dbid) in AOF
    Note over P: Pin cut-over block in repl_buffer_blocks at (cut_reploff, cut_D, cut_CRC)
    P-->>R: +AOFPSYNC <EOF_marker>
    Note over R: Disconnect sub-replicas, clear replid, bypass repl_backlog
    P-->>R: SELECT <dbid> + stripped AOF commands [D .. cut_D]
    P-->>R: <EOF_marker>$AOFCUT:<replid> <cut_reploff> <cut_D> <cut_CRC>
    Note over R: Atomically adopt (replid, cut_reploff, cut_D, cut_CRC)
    Note over P: Transition replica to REPLICA_STATE_ONLINE at pinned block
    P-->>R: Live replication stream from server.repl_buffer_blocks
```

During catch-up, the primary serves the replica from a dedicated pre-online
transfer state (`REPLICA_STATE_SEND_AOF`) before transitioning to
`REPLICA_STATE_ONLINE` at the pinned backlog block, preserving `writeToReplica`
and IO-thread invariants.

---

## 3. User-Visible Interfaces & Formats

- **RDB AUX fields** (written in `rdbSaveInfoReplAuxFields()`, ignored by older
  versions):
  - `repl-data-offset`: decimal `int64_t`
  - `repl-data-crc`: decimal `uint64_t`
  - `repl-data-offset-ver`: decimal `int` (written only when `> 1`)
- **AOF `#HDR:v1` extensions** (extending [aof-header-spec.md](aof-header-spec.md)):
  - Optional `dataoff:<D>;datacrc:<C>;` (and `dataoffver:<V>;` when `> 1`)
    fields on incremental flush headers and RESP base trailing metadata blocks.
  - `dbid:<db>;` optional hint on flush headers to enable fast block skipping
    without scanning skipped blocks for `SELECT`.
- **Replication handshake (opt-in):**
  - `REPLCONF capa data-offset-v1` (and `aof-psync` for the framed transfer
    consumer).
  - Extended `PSYNC <replid> <reploff> DATAOFF <D> <CRC>` and framed
    `+AOFPSYNC <EOF_marker>` / `$AOFCUT` response (only when negotiated).
- **Observability (TBD):** Candidate `INFO replication` / `INFO persistence`
  fields (`primary_data_offset`, `primary_data_crc`, suspension status) and a
  `DEBUG` locator helper for testing.

---

## 4. Compatibility

- **Rolling upgrades & mixed-version replicas:** Zero changes to
  `server.repl_buffer_blocks`. Older replicas ignore unknown RDB AUX fields and
  never negotiate `data-offset-v1`, continuing to use standard `PSYNC2`
  unaffected.
- **Older primaries:** A newer replica synced from an older primary receives no
  `repl-data-offset` AUX field and leaves `data_offset_valid = false`, falling
  back cleanly to `PSYNC2`.
- **`repl-compression`, IO threads, and `rename-command`:** Compression wraps
  uncompressed `repl_buffer_blocks` transparently; `parseMultibulk()` preserves
  uncompressed byte lengths; command classification checks `cmd->proc` and
  immutable subcommand names.

---

## 5. Interaction with Valkey Components

- **Full Sync (Fork Disk/Diskless, Dual-Channel, Forkless):**
  - Fork disk/diskless and `forklessSaveToDisk` emit `repl-data-offset` /
    `repl-data-crc` in RDB header AUX; 2nd replicas joining mid-BGSAVE via
    `copyReplicaOutputBuffer()` inherit the exact same snapshot metadata.
  - Dual-channel sync plumbs the loaded RDB's `rsi` into
    `dualChannelSyncHandleRdbLoadCompletion()` before draining buffered
    `pending_repl_data`.
  - Forkless socket sync (`forklessSaveToSockets`) replays inline
    `RDB_OPCODE_UPDATE` commands while `server.loading == 1` (without
    double-counting) and emits cut-over `repl-data-offset` / `repl-data-crc` in
    the RDB tail atomically with `pinForklessCohortToBacklog()`.
- **`BGREWRITEAOF` & Dynamic AOF:**
  - `data_offset` / `data_crc64` are tracked continuously even when `AOF_OFF` or
    `repl_backlog == NULL`.
  - `BGREWRITEAOF` compacts history to `[base_data_offset, current_data_offset]`;
    targets older than `base_data_offset` fall back to full sync.
  - Bases without durable `data_offset` metadata return `NO_BASE_META` on locate
    until a rewrite anchors the base.
- **Asymmetric Propagation (`REPL_AOF`, `REPL_REPLICA`, Modules, `DEBUG REPLICATE`):**
  - `primary_data_offset` strictly follows the **replication stream**
    (`REPL_REPLICA` and `DEBUG REPLICATE` advance it; `REPL_AOF` / `NO_REPLICAS`
    do not).
  - Any asymmetry suspends AOF `data_offset` positioning until the next clean
    `BGREWRITEAOF`, after which both AOF-enabled and AOF-less replicas remain
    aligned with the new base without requiring a `replid` shift.
- **Writable / Evicting Replicas (`replica-read-only no`, `replica-ignore-maxmemory no`):**
  - Local dataset mutations on a replica poison its dataset relative to the
    primary's `replid`. This permanently invalidates `data_offset_valid` for
    that `replid` and is **not** cleared by `BGREWRITEAOF` on the replica — only
    by a full resync or promotion (`REPLICAOF NO ONE`) followed by a rewrite.
- **Failover & `replid2`:**
  - `shiftReplicationId()` records inclusive `second_replid_data_offset` and
    `second_replid_data_crc` alongside `second_replid_offset`, and flushes
    `server.aof_buf` before any `replid` change so no `#HDR:v1` block spans two
    replication IDs. Preserves Valkey's existing two-slot `(replid, replid2)`
    history model.
- **Prerequisite Consistency Fixes in `unstable`:**
  - `XCLAIM` (`src/t_stream.c`): guard wall-clock `deliverytime > now` clamping
    with `!mustObeyClient(c)` so replicas preserve primary timestamps in AOF.
  - `PFCOUNT` / `PFDEBUG` (`src/hyperloglog.c`): prevent local reads on
    read-only replicas from dirtying replica AOF, and force `PROPAGATE_AOF` when
    replaying from `server.primary`.
  - Atomic Slot Migration (`src/cluster_migrateslots.c`, `src/server.c`,
    `src/networking.c`): route target propagation symmetrically through
    `propagateNow()` instead of splitting AOF from raw-proxied replica traffic.

---

## 6. Links & References

- **Related PRs:**
  - PR #3565 — AOF data integrity check support (`#HDR:v1` header format)
  - PR #5425 — Restore the replication offset from the AOF after a restart
  - PR #5765 — Allow PSYNC to ignore trailing non-data commands via `REPLCONF data-offset`
- **Related Issues:** #3884, #4412
- **Related Design Docs:** [aof-header-spec.md](aof-header-spec.md)
- **Key Source Files:** `src/aof.c`, `src/replication.c`, `src/rdb.c`,
  `src/server.c`, `src/multi.c`, `src/networking.c`, `src/cluster_migrateslots.c`

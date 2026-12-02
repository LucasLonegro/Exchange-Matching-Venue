# archiver

Module `archiver` (`io.lmb.archiver`, artifact `lmb-archiver`). One process per host (`ArchiverMain`) that
uploads the closed trading days of the cluster members on that host to the write-once bucket `lmb-worm`
(design: the S3 archive section of the coordinator's archive design; ledger and purge gate: cluster.md 5.4).
Three `UnitSource`s: event days (`EventDays`), Raft log ranges and day snapshots (`RaftLogs`). In `dist`.

Dependencies: `cluster-node` (`ArchiveLedger`), `replayer` (`ArchiveFiles`, `EventFiles.readSegments`),
`objectstore`, `schemas`. `ArchiveFiles` stays in `replayer`: replayer depends on cluster-node, the archiver on
both, nothing depends on the archiver, so there is no cycle. No Aeron client or media driver at run time.

## Files read (read-only, offline; the member keeps running)

Per member directory `<dataDir>/cluster-node/shard-S-member-M` (shard and member come from the name):
* `events/segments.dat` (recordings and first eventSeq), `events/days.dat` (tradingDate, D), `events/seg-*.idx` (last checkpoint per closed segment), `day-snapshots.txt`, `cluster/recording.log`, re-read every round.
* `archive/archive.catalog` and the `.rec` files of the event, Raft log and snapshot recordings, through `ArchiveFiles`.
* `archived.log` (`ArchiveLedger.read`), and lines appended to it (`ArchiveLedger.appendEvents`, `appendRaft`, `appendSnapshot`); the archiver is its only writer.

## Units

`ArchiveUnit` (member, kind, tradingDate, key, metadata, `writeContent`, `confirm`) and `UnitSource.pending(member,
ledger, store)`. The archiver merges the units of all sources per member, sorted by trading date (stable; each
source lists oldest first).

`EventDays`: day i of `days.dat` (D) is closed once a segment with firstSeq > D is listed (the member rolled its
recording after the DayRolled; the live segment is never read). The day is `[max(D_prev+1, first retained
seq) .. D]` (D_prev = the previous day start, 0 for the first); a unit is each run of consecutive eventSeqs of it the
member holds, from each closed segment's `[firstSeq .. last recorded seq]` (the last seq read from the segment's
last `seg-*.idx` checkpoint to its end, cached). Normally one run, the whole day, possibly over several segments (a
restart mid-day continues at the next seq). A member that was down or re-seeded across a roll has a segment that
stops mid-day and a next one that starts after a gap (one past the snapshot it loaded): each part is its own unit,
so every segment's own range gets covered and the member's event purge is not held. Units the ledger covers are
skipped. A run starting at D_prev+1 is dated by D_prev's DayRolled (`00000000` before the first roll); any other run
(the member does not hold its day start) by a peer's object containing it (`list events/shard-S/`); without one the
unit waits (WARN once). Reading follows the segments, drops duplicates, requires the run contiguous and, when it
ends at D, the event at D to be the `DayRolled` named in `days.dat`; anything else (a recording gone,
a purge or roll in progress, a torn index) is a `SourceChangedException`: the unit is skipped this round
(`lmb_archiver_source_changed_total`) and the later units of the member still go.

`RaftLogs`: purge points are the day snapshots of `day-snapshots.txt` that `recording.log` confirms (valid CM and
service SNAPSHOT entries, recordings present; the `LogPurger` rule). Ranges `[logStart, P1), [P1, P2), ...` between
consecutive confirmed positions; the first starts at the member's log start (`RaftLogReader.startPosition()`, the
term recording start: on a re-seeded member it is wherever its seeded log begins), so `raftCoveredUpTo(recording
start)` reaches keep. A snapshot position is committed, and the range after the newest day snapshot (the live day) is
never read. A range is skipped when `raftCoveredUpTo(start) >= end`. Cut points are the confirmed day snapshots plus the
`day-snapshots.txt` positions already archived (`snapshot` line): once archived, a day snapshot's recordings may
be purged and the log start moved to a segment boundary before it, and the next range must still start there and
keep its date. A range is dated by the newest cut point at or before its start (`00000000` if none: the first day, or a re-seeded log not starting at a day
snapshot); a snapshot by its own `day-snapshots.txt` date. So `raftlog/shard-S/<d>/` holds the snapshot that starts
day d and the log of day d. A missed day snapshot makes one range span two days. Ranges are read through
`ArchiveFiles` cursors over the term recordings (reassembled messages; a leading continuation fragment is dropped);
the last entry must end exactly at the range end, else `SourceChangedException`. A `SourceChangedException` of one
source no longer drops the member's other sources for the round.

## Objects

`events/shard-<S>/<yyyymmdd>/<firstSeq>-<lastSeq>.events.gz`: gzip of `LMBEV001`, shardId i32, tradingDate i32,
firstSeq i64, lastSeq i64 (LE), then per event `[length i32 LE][event bytes as served on the event stream]`
(`EventDayFormat`, with a `Reader`). `content-sha256` = SHA-256 of the uncompressed content, so every member
produces the same value. Metadata: `kind=events`, `shard`, `trading-date`, `first-seq`, `last-seq`.

`raftlog/shard-<S>/<yyyymmdd>/<startPos>-<endPos>.raft.gz` (`RaftLogFormat`, uncompressed, LE): `LMBRL001`, shardId
i32, tradingDate i32, startPos i64, endPos i64, termCount i32, termCount x (leadershipTermId i64, termBaseLogPosition
i64) (the `recording.log` terms meeting the range); then per log entry `[endPosition i64][length i32][message]`, the
message being the reassembled cluster log message (SBE header of the cluster codecs first; frame headers and padding
dropped). Replay: `new RaftLogDecoder(handler).decode(buffer, 0, length, endPosition)`. Metadata `kind=raft`,
`shard`, `trading-date`, `start-position`, `end-position`. Ledger `raft <start> <end> <key> <sha>`.

`raftlog/shard-<S>/<yyyymmdd>/snapshot-<logPosition>.gz`: `LMBSN001`, shardId i32, tradingDate i32, logPosition i64,
leadershipTermId i64, sectionCount i32; per section (CM, serviceId -1, first; then service 0): serviceId i32, the
recording's messages `[length i32][bytes]`, then length -1. Metadata `kind=snapshot`, `shard`, `trading-date`,
`log-position`. Ledger `snapshot <logPosition> <key> <sha>`.

**Identical across members (tested, three members, a leader change and a restarted member in the range):** the range
and snapshot contents (hence content-sha256) are the same on every member, so one key per unit, no `member-<M>/`
level. Raw `.rec` bytes would differ (frame session/term ids, the snapshot publications' ids); the formats keep only
positions, messages and the recording.log term ids/bases. A re-seeded member's seeded snapshot is `ALREADY_PRESENT`.

Per unit: build `<tmpDir>/unit-*.tmp` (gzip, sha of the uncompressed bytes), `putIfAbsent`, then:
`UPLOADED` / `ALREADY_PRESENT` -> confirmation line (`events`, `raft`, or `snapshot`) appended to the member's
`archived.log` (which releases the purge gate); `CONFLICT` -> ERROR naming both shas, `lmb_archiver_conflicts_total`,
no ledger line (the member keeps this data), next unit. The tmp file is deleted in every case; leftovers of a crash
are deleted at start.

## Loop

A round every `pollSec` over every member, only inside the window (checked before each unit). A store error
(any IOException from list/put) ends the round with a WARN; the next round comes after `backoffSec * 2^(n-1)`,
capped at `maxBackoffSec`, and the backoff resets after a clean round. Other failures are logged and the loop
goes on: the process never exits on its own. SIGTERM: `stop()` makes the content being built fail at its next
write (tmp file removed); an upload already in `putIfAbsent` may finish (the hook waits `stopTimeoutSec`, then
the JVM exits and the next start deletes the tmp file; an unconfirmed upload is answered `ALREADY_PRESENT` on the
next round). Prints `LMB_READY archiver <lmb.instance.id>` once the store is open and the loop started.

## Read-back (`ArchiveReplay`)

`ArchiveReplay.verify(store, shard, fromSnapshot, factory, tmpDir)` replays a shard from the bucket alone (no member
file): restores a fresh machine from the service section of `snapshot-<P>.gz` (`fromSnapshot`, -1 = the earliest
archived; replayer `SnapshotLoader.load(messages, P, machine)`), then follows the `.raft.gz` ranges contiguously from P
(at each position the range with `start <= position < end` reaching furthest, entries ending at or before the
position skipped: overlapping ranges of a re-seeded member are fine) through `RaftLogDecoder` into the replayer's
`ReplayVerifier`, which compares every produced event with the `events/` objects (read in eventSeq order, one in
memory at a time; a gap in them ends the comparison). At each archived snapshot it passes, the machine's own
`takeSnapshot` bytes must equal that snapshot's CHUNK bytes. A range whose last entry does not end at its key's end
is an IOException. `Result`: start, end position (last range end), position of the last command, ranges,
entries, events compared/unverified (the roll's post-`DayRolled` header events at the end are in the next, still
open, event day), snapshots matched, last chain hash, divergence or snapshot mismatch; `ok()`. Downloads go to
`tmpDir` and are deleted. No CLI yet (call it from a test or jshell).

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `lmb.archiver.memberDirs` | every `<lmb.data.dir>/cluster-node/shard-*-member-*` present at start | Comma list of member directories. |
| `lmb.archiver.bucket` | `lmb-worm` | Bucket (`ObjectStores.open`, `lmb.s3.*` keys, `lmb.s3.localDir` for a local directory). |
| `lmb.archiver.pollSec` | 60 | Round interval. |
| `lmb.archiver.window` | empty (always) | `HH:mm-HH:mm`, may cross midnight; uploads only inside. |
| `lmb.archiver.zone` | `Europe/Paris` | Zone of the window. |
| `lmb.archiver.backoffSec` / `maxBackoffSec` | 5 / 300 | Store error backoff. |
| `lmb.archiver.tmpDir` | `<lmb.data.dir>/archiver/tmp` | Objects being built. |
| `lmb.archiver.stopTimeoutSec` | 30 | SIGTERM wait for an upload in flight. |
| `lmb.archiver.metricsPort` / `bindHost` | 9830 + instance / `0.0.0.0` | Prometheus; 0 disables. |

Topology: a profile can leave `memberDirs` empty (the members of the host under `lmb.data.dir` are found), or
list `<lmb.data.dir>/cluster-node/shard-S-member-M` for every (S, M) whose `lmb.shard.S.member.M.host` is this host.

## Metrics (labels `shard`, `member`)

`lmb_archiver_last_archived_date` (yyyymmdd), `_pending_units` (closed units not in the ledger, last round),
`_uploaded_bytes_total`, `_uploaded_objects_total`, `_already_present_objects_total`, `_failures_total` (store
errors), `_conflicts_total`, `_source_changed_total`, `_last_success_timestamp_seconds`. Unlabelled:
`lmb_archiver_backoff_seconds`, `lmb_archiver_in_window`.

## Tests

* `ArchiverClusterTest`: three members, real matcher, event retention `days=1` with `requireArchived=true`, three
  day rolls, a follower restarted in the middle of a day (two recordings). Outside the window nothing is uploaded
  and nothing is purged; a failing store (WARN, failures metric, no ledger line, no tmp file) then recovering:
  3 objects uploaded, 6 `ALREADY_PRESENT` (the restarted member's day included), the same three keys for every
  member, 3 ledger lines each, nothing of the live day; a second round does nothing; each object decodes to exactly
  the events the event stream serves for its range; retention then purges the archived days on every member; a
  planted object on a later day's key gives 3 conflicts and no ledger line while the following day is archived.
* `ArchiverRaftTest` (ports 33600+): three members, 64 KiB segments, `log.retainDays=1`, gate on, leader change and
  restart in day 1. Before the archive the log purge is held; one round: 9 objects uploaded, 18 `ALREADY_PRESENT`,
  identical raft/snapshot ledger lines (key and sha) on every member, nothing left; a range decodes to exactly the
  entries `RaftLogReader` reads on every member, its header names >= 2 terms; a snapshot has the CM and service
  sections; the gate then releases (log start moves, the oldest day snapshot goes). A follower away for three rolls
  is re-seeded; after two more rolls its ledger covers from its re-seeded log start and its purge runs (held 0).
* `ArchiveEndToEndTest` (ports 33700+): three members, 64 KiB segments, event retention 1 day and `log.retainDays=1`
  under the gate, every source, `FileObjectStore`, 12 rolls of 600 orders. Three rolls without the archiver: log
  start 0, first event seq 1, both held. Then a round after each roll: every member's log start and first event
  seq move, held 0, and its directory size stays within 25% of the second purged day's. A follower away three rolls
  is re-seeded; two rolls later its log and event purges run (held 0): its pre-outage segment, which stops
  mid-day, and the seeded one, which starts after a gap, are archived as separate runs. Before that, the archiver
  two rolls behind (its last archived day snapshot purged, log start below it): the next range still starts at that
  snapshot with its date, no `00000000` range past position 0. The archive alone (`ArchiveReplay`) from
  the first day snapshot: no divergence, every snapshot passed equals the replayed machine, ends at the newest day
  snapshot, and its last chain hash is the one of the member's own `CommandApplied` for the last roll; from the
  previous day snapshot it ends the same.
* `ArchiverUnitTest`: window (midnight crossing, always, bad values), format round trip and key, member dir names
  and scan, missing or torn member files and missing recordings (skipped, nothing confirmed, no crash), crash
  leftovers deleted at start, `stop()` abandons a unit being built and removes its tmp file.
* `ArchiverShard` (test) is a copy of the replayer's `TestShard`: cluster-node publishes no test-jar.

## Known gaps

* Read-back has no CLI and no "rebuild a member directory from the bucket" (it proves the content, it does not
  restore a member; a member with a lost disk re-seeds from its peers).
* A re-seeded log not starting at a day snapshot gets a first range dated `00000000` (no peer lookup as for
  events): a misfiled date folder, harmless for replay (`ArchiveReplay` ignores dates).
* Overlapping ranges with different bounds (a member whose log start differs, e.g. re-seeded) are separate objects
  under different keys, so the bucket holds those bytes twice; `ArchiveReplay` handles the overlap.
* A day's content is read from the start of its recording (`seg-*.idx` is used only for a segment's last seq);
  fine for a day, slow for a huge one. A member that held part of a day uploads that part as its own object beside
  the peers' whole day (bytes stored twice; `ArchiveReplay` takes the furthest-reaching object per first seq and
  skips overlaps).
* A member that holds only part of its oldest day waits for a peer's object to learn the date; if no peer ever
  archives it (all members partial), that unit stays pending (WARN once) and its events are never purged.
* A conflict needs an operator (inspect both objects; remove the wrong one under GOVERNANCE).
* Deploy is wired (local `archiver-0`, hosted `lmb-archiver.service`, baremetal/prod, k8s sidecar per member pod;
  operations.md 4.11); a host without a running archiver purges nothing under the gate and its disk grows (alerts:
  `lmb_cluster_purge_held_segments`, `lmb_cluster_log_purge_held_bytes`).

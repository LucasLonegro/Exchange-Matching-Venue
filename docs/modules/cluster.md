# cluster-node and cluster-client

Packages `io.lmb.cluster` (module `cluster-node`, artifact `lmb-cluster-node`) and
`io.lmb.cluster.client` (module `cluster-client`, artifact `lmb-cluster-client`).

## 1. What the modules do

**cluster-node** runs one member of a shard's Aeron Cluster per JVM: media driver (embedded by
default), Archive, ConsensusModule and a ClusteredServiceContainer whose service
(`ShardClusteredService`) wraps the `ShardStateMachine` loaded with `ShardStateMachineFactory.load()`.
Every member (not only the leader) materialises the shard's event stream into its own Archive and
serves it to consumers. It also contains the DR backup (`ClusterBackupMain`) and the reader for the
recorded Raft log (`RaftLogReader`, section 6).

**cluster-client** is the production `VenueClients` implementation (registered as a
`VenueClients.Provider` service): `CommandClient` = Aeron Cluster ingress session with leader redirect
and non-blocking reconnect; `EventStreamClient` = event stream consumer with dedupe by `eventSeq`, gap and
stall detection and member failover.

Ingress messages are raw LMB SBE commands. Cluster time is in nanoseconds (`NanosecondClusterClock`);
the machine receives `logPosition` = Aeron log position *after* the entry and `timestampNs` = the
entry's cluster timestamp.

## 2. Main classes

cluster-node (`io.lmb.cluster`)

| Class | Role |
|---|---|
| `ClusterNodeMain` | `main`: `NodeConfig.from(Topology.load())`, launches `ClusterNode` + `NodeMetrics`, prints `LMB_READY cluster-node <shard>-<member>`. |
| `NodeConfig` | All member keys (table below); public fields so tests can adjust them. `memberDir()`, `clusterId()`. |
| `ClusterNode` | Assembles driver, Archive, ConsensusModule, container, `EventStore`, `EventStreamServer`, periodic and day-roll snapshot triggers, log purger, log-behind watchdog. `role()`, `commitPosition()`, `snapshotCount()`, `triggerSnapshot()`. |
| `DayRollSnapshotTrigger`, `DaySnapshots` | Leader snapshots after each advancing day roll; `<memberDir>/day-snapshots.txt` lists the day snapshots (section 7). |
| `LogPurger` | Raft log retention `lmb.cluster.log.retainDays` (section 7). |
| `ArchiveLedger` | `<memberDir>/archived.log`: what the archiver confirmed in the bucket; gates both purges (5.4, 7). |
| `LogSeeder` | Start-up re-seed of a member whose log ends before the peers' purged logs start; check used by the watchdog. |
| `ShardClusteredService` | `ClusteredService` around the machine: commands, timers, snapshots (HEADER/CHUNK*/END). |
| `EventStore`, `EventIndex` | Writes the event recording, its index and the day index; rolls segments at day start (section 5). |
| `EventStreamServer` | Serves the EVENT_CONTROL protocol, starts Archive replays toward consumers. |
| `NodeMetrics` | Prometheus endpoint (`lmb_cluster_*`). |
| `ClusterBackupNode`, `ClusterBackupMain` | Aeron `ClusterBackup` for DR. |
| `RaftLogReader`, `RaftLogDecoder` | Read back committed log entries (section 6). |
| `SharedSecretAuthenticator` | Ingress authentication with `lmb.cluster.secret` (constant-time compare). |

cluster-client (`io.lmb.cluster.client`): `ClusterVenueClients` (+`Provider`), `ClientConfig`,
`ClusterCommandClient`, `ClusterEventStreamClient`, `EventProtocol` (wire layout in its javadoc),
`SharedSecret`.

## 3. Configuration

Keys are read through `io.lmb.common.Topology` (topology file, then system properties / environment).
Defaults are the local profile.

### Member (`NodeConfig.from`)

| Key | Default | Meaning |
|---|---|---|
| `lmb.shard.id`, `lmb.member.id` | 0, 0 | Identity. |
| `lmb.data.dir` | `./data` | Member data under `<dir>/cluster-node/shard-S-member-M/`. |
| `lmb.aeron.dir` | per member under `/dev/shm` | Aeron dir; required when the driver is external. |
| `lmb.driver.embedded` | true | false = use the external driver at `lmb.aeron.dir`. |
| `lmb.driver.threading` | SHARED | SHARED, SHARED_NETWORK, DEDICATED. |
| `lmb.cluster.idle` | backoff | Idle strategy for driver/CM/service/server: backoff, sleep, yield, busy. |
| `lmb.archive.threading` | SHARED | SHARED or DEDICATED. |
| `lmb.driver.termLength` | 256k | Default publication term (ingress, control). |
| `lmb.cluster.logTermLength` | 1m | Raft log term length. |
| `lmb.events.termLength` | 1m | Event recording term length. |
| `lmb.cluster.snapshotTermLength` | 1m | Snapshot channel term (>= 512k: chunks are up to 32 KiB). |
| `lmb.archive.segmentLength` | 64m | Archive segment file length (raised to the largest term length). |
| `lmb.archive.fileSyncLevel`, `lmb.cluster.fileSyncLevel` | 0 | 0 none, 1 data, 2 data+metadata. Production: 1 or 2. |
| `lmb.cluster.leaderHeartbeatIntervalMs` | 200 | |
| `lmb.cluster.leaderHeartbeatTimeoutMs` | 3000 | Failure detection time. |
| `lmb.cluster.electionTimeoutMs` | 1000 | |
| `lmb.cluster.startupCanvassTimeoutMs` | 10000 | |
| `lmb.cluster.sessionTimeoutMs` | 10000 | Ingress session timeout (clients send keep-alives). |
| `lmb.cluster.maxSessions` | 128 | Concurrent ingress sessions. |
| `lmb.cluster.snapshotIntervalSec` | 0 | Leader snapshots this often; 0 = off. |
| `lmb.cluster.snapshotOnDayRoll` | true | Leader snapshots once per DayRollover that advanced the date (section 7). |
| `lmb.cluster.daySnapshotTimeoutMs` | 30000 | Day snapshot requested but not in the recording log after this: failure, requested again. |
| `lmb.cluster.log.retainDays` | 0 | Keep the Raft log needed to recover from the day snapshot of N rolls ago; 0 = never purge. |
| `lmb.cluster.log.purgeIntervalSec` | 60 | Purger re-check interval (it also runs right after each day snapshot). |
| `lmb.cluster.log.seedFromPeers` | true | At start, re-seed from the latest snapshot if the log ends before the peers' logs start (members > 1). |
| `lmb.cluster.log.seedProbeTimeoutMs` | 10000 | Start-up probe waits this long for one peer archive to answer; none = no check. |
| `lmb.cluster.log.behindCheckSec` | 30 | Watchdog interval for a running follower whose commit stands still; 0 = off. |
| `lmb.cluster.secret` | unset | Ingress shared secret; unset = no authentication. |
| `lmb.cluster.metrics.enabled` | true | Prometheus on member base port + `METRICS_OFFSET`. |
| `lmb.events.indexInterval` | 64 | One index entry every N events. |
| `lmb.events.serverHeartbeatMs` | 250 | HEARTBEAT interval to consumers. |
| `lmb.events.sessionTimeoutMs` | 10000 | Consumer session expiry without KEEPALIVE. |
| `lmb.events.maxSessions` | 256 | Concurrent consumers per member. |
| `lmb.events.retention.maxSegments` | 0 | Keep at most N closed event segments (0 = unlimited); see 5.4. |
| `lmb.events.retention.maxAgeSec` | 0 | Delete closed segments older than this (0 = unlimited). |
| `lmb.events.retention.days` | 0 | Keep the closed segments of the last N trading days (0 = unlimited); see 5.4. |
| `lmb.events.retention.intervalSec` | 60 | How often retention runs. |
| `lmb.cluster.purge.requireArchived` | true | Event retention and the log purge delete only what `archived.log` covers (5.4, 7); false = as configured (tests and the soak without an archiver). |

### Backup (`ClusterBackupMain`)

| Key | Default | Meaning |
|---|---|---|
| `lmb.shard.id` | 0 | Shard to back up. |
| `lmb.backup.host` | 127.0.0.1 | Address the backup listens on (must be reachable by the members). |
| `lmb.backup.<shard>.basePort` | 20000 + 1000*shard + 900 | Uses the same `*_OFFSET`s as a member. |
| `lmb.backup.aeron.dir` | `lmb-backup-<shard>` next to the member aeron dir | Never a member's aeron dir. |
| `lmb.backup.sourceType` | FOLLOWER | ANY, LEADER or FOLLOWER. |
| `lmb.backup.coolDownMs` | 5000 | Pause after a reset (e.g. the leader answered a FOLLOWER query); Aeron's default is 30 s. |
| `lmb.backup.queryIntervalSec` | 3600 | How often new snapshots are fetched; the live log is recorded continuously. |
| `lmb.backup.progressTimeoutMs` | 10000 | No progress for this long => reset and query again. |

Data under `<lmb.data.dir>/cluster-backup/shard-S/{archive,cluster}`. The backup retrieves the latest
snapshots (consensus module + service), then records the live log from the log source member; its state
goes BACKUP_QUERY -> SNAPSHOT_RETRIEVE -> LIVE_LOG_RECORD -> LIVE_LOG_REPLAY -> UPDATE_RECORDING_LOG ->
BACKING_UP (`ClusterBackupNode.state()`; progress is logged). Its directory can be read with
`RaftLogReader.open(dir)`; its log may start at the retrieved snapshot (check `startPosition()`) and
is identical to the members' from there (tested).

### Client (`ClientConfig.from`)

| Key | Default | Meaning |
|---|---|---|
| `lmb.client.host` | 127.0.0.1 | Address members reply to (response, data and egress endpoints). |
| `lmb.client.driver.embedded` | true unless `lmb.aeron.dir` is set | |
| `lmb.client.aeron.dir.base` | `/dev/shm` | Parent of the embedded driver's directory (deleted on close). |
| `lmb.client.termLength` | 256k | |
| `lmb.cluster.secret` | unset | Credentials `"lmb:"+secret`. |
| `lmb.client.peerTimeoutMs` | 2000 | |
| `lmb.client.messageTimeoutMs` | 5000 | Cluster connect timeout. |
| `lmb.client.keepAliveIntervalMs` | 1000 | |
| `lmb.client.reconnectBackoffMs` | 200 | |
| `lmb.events.connectTimeoutMs` | 2000 | No REPLAY_STARTED/UNAVAILABLE in time => next member. |
| `lmb.events.heartbeatTimeoutMs` | 3000 | |
| `lmb.events.stallTimeoutMs` | 5000 | No progress while the member reports newer events. |
| `lmb.events.keepAliveIntervalMs` | 250 | |
| `lmb.events.memberCooldownMs` | 1000 | Abandoned member is skipped this long (x10 for TOO_OLD/GAP). |
| `lmb.events.preferredMember` | -1 | Otherwise last known leader, else round robin. |
| `lmb.events.rehomeAfterMs` | 10000 | Move back to the leader when caught up. |

## 4. Ports and streams

Member base port = `Topology.memberBasePort(shard, member)` (default `20000 + 1000*shard + 100*member`).

| Offset | Constant | Use |
|---|---|---|
| +0 | `ARCHIVE_CONTROL_OFFSET` | Archive control (UDP). Also the archive endpoint in the cluster members string. |
| +1 | `ARCHIVE_REPLICATION_OFFSET` | unused (replication uses ephemeral ports) |
| +2 | `INGRESS_OFFSET` | Cluster ingress |
| +3 | `CONSENSUS_OFFSET` | Consensus |
| +4 | `LOG_OFFSET` | Raft log (manual control mode) |
| +5 | `CATCHUP_OFFSET` | Catch-up |
| +6 | `EVENT_CONTROL_OFFSET` | Event stream requests, stream 7000 |
| +7 | `ARCHIVE_RESPONSE_OFFSET` | consensus endpoint of the start-up re-seed's ClusterBackup (before the CM starts); archive responses use ephemeral ports |
| +8 | `BACKUP_OFFSET` | ClusterBackup catch-up endpoint (backup, and a member's start-up re-seed) |
| +9 | `METRICS_OFFSET` | Prometheus HTTP `/metrics` |

Client side: response stream 7001 and data stream 7002 on ephemeral ports of `lmb.client.host`.
Local IPC inside a member: archive local control `aeron:ipc?term-length=64k`, event recording
`aeron:ipc?alias=lmb-events` stream 7010, scan replays stream 7011.

Test port ranges: cluster-node 31000-31999, cluster-client 32000-32999 (`TestCluster` uses base + 10*member).

## 5. Event stream

### 5.1 Recording

`ShardClusteredService` passes every machine event to `EventStore.append`, which offers it to an
exclusive IPC publication created with `AeronArchive.addRecordedExclusivePublication`, so the member's
own Archive records it. The machine is deterministic, so all members hold byte-identical streams
(tested). Every start of the service opens a **new recording ("segment")** whose first eventSeq is
`max(lastRecordedSeq, machineLastSeqAfterSnapshot) + 1`. While the log replays after a restart, events
with `eventSeq <= lastRecordedSeq` are dropped (already recorded). A member restored from a snapshot
whose event files were lost starts at `S+1` and answers `TOO_OLD` for earlier events.

**Day segments.** When `append` records a `DayRolled` (eventSeq D, the day start), it adds (tradingDate,
D) to the day index and the next event (D+1, the first of the day-start header in the same log entry)
goes to a new segment: the new recording is started, the old one drained and stopped, and the index
switches in one step. So a closed segment is `[D_prev+1 .. D]`: the header of a day, the day, and the
DayRolled that ends it (several segments if the service restarted that day). The cut depends only on
eventSeq: identical on every member and after a crash at any point (a crash between DayRolled and the
roll just means the restart opens the D+1 segment). A roll costs the service thread about 3-20 ms
(two Archive control round trips, two fsyncs; logged, `lmb_cluster_segment_roll_ns`).
Note: the boundary is D+1, i.e. inside the DayRollover log entry (before its header and
CommandApplied), not after the entry, so that the day's header belongs to the day's segment.

### 5.2 Index (`<memberDir>/events/`)

* `segments.dat`: 16-byte LE records `(recordingId, firstSeq)`, rewritten atomically (tmp + move + fsync).
* `seg-<recordingId>.idx`: 16-byte LE `(eventSeq, startPosition)` every `lmb.events.indexInterval`
  events (not fsynced). On start every segment is validated against the Archive catalog and its last
  eventSeq found by replaying its tail, so a lost or torn index only costs scanning.
* `days.dat`: 16-byte LE `(tradingDate:i32, 0:i32, dayRolledSeq:i64)` per retained day start, rewritten
  atomically at each DayRolled and after retention. On start it is checked (record size, increasing seqs)
  and merged with the DayRolled events the tail scans see (a DayRolled recorded just before a crash is
  the last event of its segment) and with the day start the loaded snapshot carries (section 7); a missing
  or invalid file is rebuilt by scanning every segment. Days past both the recorded range and the
  machine's restored seq, or before the first retained seq - 1, are dropped. A re-seeded member thus holds
  the shard's latest day start although its DayRolled lies in events it never recorded; retention counts
  that day like the others, so the member purges like its peers from the next roll on. `EventIndex.days()`,
  `latestDayStart()` (0 = never rolled), `latestTradingDate()`.

### 5.3 Serving (EVENT_CONTROL)

A consumer sends REQUEST(afterSeq, response and data endpoints) to member base + 6, stream 7000.
afterSeq is an eventSeq or a start the member resolves: `LATEST` (-1) = its last seq, `DAY_START` (-2) =
its latest day start but never before its first retained seq - 1 (0 on a shard that never rolled),
`EARLIEST` (-3) = first retained seq - 1. A member that has not applied the latest DayRolled yet
(lagging) resolves DAY_START to the previous day start; a member rebuilt from a snapshot without event
files resolves it to its first seq - 1 (it may lack the header). A re-seeded member that kept older event files
resolves it to the shard's day start (from the seeded snapshot) and answers GAP: the client asks a peer. `ClusterEventStreamClient` adopts the
resolved value from the first REPLAY_STARTED (`resolvedStart()`), so a failover continues by seq. The member answers REPLAY_STARTED (Archive replay session id, resolved afterSeq, endSeq or
-1 when following live) or UNAVAILABLE (NOT_READY, TOO_OLD, GAP, BUSY, ERROR, WRONG_SHARD, with the
member's first/last seq), then HEARTBEATs every 250 ms while KEEPALIVEs arrive. The events arrive as an
Archive replay on the consumer's data endpoint (stream 7002), starting at the nearest index entry at or
before the wanted seq, so up to `indexInterval` duplicates are possible; the client drops them. Closed
segments are replayed bounded, the live one follows live. When a followed live segment ends (day roll)
the replay ends and the client asks the same member again for the rest (once without progress, then it
fails over). A request that lands during a roll (live recording stopped, successor not yet in the index)
is held by the server for up to 1 s instead of being refused. TOO_OLD answers are retried (a member may
be lagging); once every member answered TOO_OLD for the current position the client logs it once and
exposes `isTooOld()`, `firstRetainedSeq()` (smallest first seq in the answers), `tooOldEvents()`; it does
not move by itself: the consumer restarts from EARLIEST or DAY_START. Full wire layout: `EventProtocol`
javadoc.

### 5.4 Retention

`EventStore` purges closed segments (never the live one) according to `lmb.events.retention.*`
(`EventRetention`, the stricter rule wins, always an oldest prefix): the oldest segments beyond
`maxSegments`, those whose recording stopped more than `maxAge` ago, and with `days` = N those ending at
or before the day start N days before the latest one (so the N closed trading days before the current
one stay, however many segments each has). They are removed from `segments.dat` first, then their
Archive recording is purged (retried while a replay holds it) and the index file deleted; day starts
before the new first seq - 1 leave `days.dat`. Afterwards the member's first available eventSeq moves
forward and requests for older events get `TOO_OLD`.

Purge gate (`lmb.cluster.purge.requireArchived`, default true): of the segments selected, only the oldest
prefix whose whole eventSeq range `<memberDir>/archived.log` covers (`ArchiveLedger.eventsCovered`, union of
`events` lines) is purged; the rest stays served. The ledger is written by the archiver (another process) and
re-read at every pass, so its new lines release the purge without a restart. A last line without `\n` is
ignored, malformed lines are skipped (WARN once), a missing or unreadable file is empty. Held segments:
`lmb_cluster_purge_held_segments` (last pass) and one WARN per day start naming the range and the ledger.
The gate never fails the member: nothing archived = nothing purged.

Metrics: `lmb_cluster_first_event_seq` (first retained), `lmb_cluster_day_start_seq`,
`lmb_cluster_trading_date`, `lmb_cluster_retained_days`, `lmb_cluster_event_segments`,
`lmb_cluster_segment_rolls`, `lmb_cluster_segment_roll_ns`.

## 6. Reading the Raft log back (for the shadow replayer)

### 6.1 Where it is

* `<memberDir>/cluster/recording.log` (`io.aeron.cluster.RecordingLog`): TERM entries
  `(recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp)` - `logPosition` is
  the end of the term, `-1` for the open (last) term - and SNAPSHOT entries (`serviceId` -1 = consensus
  module, 0 = our service) whose `recordingId` is the snapshot recording and `logPosition` the snapshot
  position. Invalidated entries have `isValid == false`; skip them.
* `<memberDir>/archive/`: `archive.catalog` and segment files `<recordingId>-<segmentBasePosition>.rec`.
  The log is one recording per member, extended across terms (a term may start a new recording, so
  always take the recordingId from the TERM entry). A segment file holds the raw term data from
  `segmentBasePosition` (see `AeronArchive.segmentFileBasePosition`): standard Aeron frames, 32-byte
  data header, 32-byte aligned, `HDR_TYPE_PAD` frames at term ends, BEGIN/END flags for fragmented
  messages. The position of a frame is `segmentBasePosition + fileOffset`.
* The committed part of the log is byte-identical on every member (frame headers differ only by
  session/term ids after a leader change), so any member, or a ClusterBackup's archive, can be read.

### 6.2 What an entry is

Each message (after reassembly) starts with an 8-byte SBE header of the cluster codecs
(`io.aeron.cluster.codecs`, schema id 111):

| Template | Message | What to do |
|---|---|---|
| 1 | `SessionMessageHeader` (block 24: leadershipTermId, clusterSessionId, timestamp) | Bytes after the first 32 (`AeronCluster.SESSION_HEADER_LENGTH`) are the raw LMB command. Call `machine.onCommand(cmd, logPosition, timestamp)`. |
| 20 | `TimerEvent` (leadershipTermId, correlationId, timestamp) | `machine.onTimer(correlationId, logPosition, timestamp)`. |
| 21, 22 | `SessionOpenEvent`, `SessionCloseEvent` | Ignore (our service does nothing on them). |
| 23 | `ClusterActionRequest` | Snapshot marker; ignore for replay. |
| 24 | `NewLeadershipTermEvent` | Ignore (time unit check only). |
| 25 | `MembershipChangeEvent` | Ignore. |

`logPosition` for an entry is the position **after** its last frame (`Header.position()` in Aeron),
exactly what the live machine received. Replaying the commands and timers in log order from position 0
into a fresh machine reproduces the event stream byte for byte (tested by `RaftLogReaderTest`).

### 6.3 Committed vs recorded

A member's recording may extend past the commit position (entries appended but not yet acknowledged
by a quorum; on a stopped member they can be truncated by the next election). Ended TERM entries and
SNAPSHOT positions are known committed. For the open term, bound reads by the commit position when you
have it (live member: `ClusterNode.commitPosition()`, the `Cluster commit-pos` counter, or
`ClusterTool <clusterDir> describe`); otherwise the recorded end is the best available bound. The
shadow replayer only compares against events that the live stream has published, and the stream only
contains committed entries, so an uncommitted tail can never be confirmed, only left unmatched.

### 6.4 API (`io.lmb.cluster.RaftLogReader`)

Offline, read-only, no media driver needed:

```java
try (RaftLogReader log = RaftLogReader.open(memberDir))   // dir containing cluster/ and archive/
{
    long from = log.startPosition();          // 0 unless the log was purged after a snapshot
    long to = log.recordedPosition();         // or a commit position you trust
    long reached = log.read(from, to, new RaftLogReader.Handler()
    {
        public void onCommand(long logPosition, long timestampNs, long clusterSessionId,
                              DirectBuffer buffer, int offset, int length) { machine.onCommand(...); }
        public void onTimer(long logPosition, long timestampNs, long correlationId) { machine.onTimer(...); }
    });
    // reached = position after the last complete entry delivered; resume later with read(reached, ...)
}
```

* `RaftLogReader.open(clusterDir, archiveDir)` opens other layouts, e.g. a ClusterBackup's
  `<lmb.data.dir>/cluster-backup/shard-S/{cluster,archive}` (`open(dir)` works there too).
* `onTimer` and `onClusterMessage(templateId, ...)` are default methods; the template ids are
  `RaftLogDecoder.*_TEMPLATE_ID`. Per-entry delivery is allocation-free and zero-copy (the buffer is
  the read-only mapped segment file, or a reassembly buffer for fragmented entries).
* `terms()` / `snapshots()` expose the recording log entries; `knownCommittedPosition()` the highest
  position known committed (ended terms, snapshots).
* `from` must be an entry boundary (0, a snapshot `logPosition`, or a value returned by `read`).
* Reading the files of a running member is safe up to its commit position (data below the Archive's
  recorded position is complete). To follow a live member, use the Archive instead: connect an
  `AeronArchive` to the member (`aeron:udp?endpoint=<host>:<base+0>`, or the IPC local control channel
  when on the same driver), `replay(recordingId, from, AeronArchive.REPLAY_ALL_AND_FOLLOW ... )` and
  poll the replay subscription with `new FragmentAssembler(new RaftLogDecoder(handler))`;
  `RaftLogDecoder` dispatches to the same `Handler`.
* If `startPosition() > 0`, the machine must first be restored from the service snapshot at
  `startPosition()` (SNAPSHOT entry with serviceId 0). Snapshot loading is not wrapped by this API yet.

## 7. Snapshots, log growth, recovery

* Snapshots: day roll (below), `lmb.cluster.snapshotIntervalSec` on the leader, or
  `ClusterTool <clusterDir> snapshot`. The service snapshot is HEADER(type 1, version 1, shardId,
  lastEventSeq, logPosition, dayRollDate i32, dayStartSeq i64, dayRollPosition i64), CHUNK(type 2, machine
  bytes)*, END(type 3, chunkCount, lastEventSeq). The day fields (latest roll applied: trading date,
  DayRolled eventSeq, entry log position; 0/0/-1 if none) are restored on load (`day_roll_date`, the
  roll's coverage, `day_snapshot_date` when the snapshot covers it) and the day start goes to the event
  store's day index.
  Timers live in the CM snapshot.
* Day-roll snapshot (`snapshotOnDayRoll`): every member's service records the log position of the
  latest entry that emitted `DayRolled` (live or replayed). The leader's `DayRollSnapshotTrigger`
  requests a snapshot (ClusterControl toggle) while that roll has no valid service SNAPSHOT entry at or
  after it in `recording.log`. Coverage, not the event, drives it: a restart replays only rolls after its
  snapshot (no duplicate), a leader elected between roll and snapshot takes it, a periodic or manual
  snapshot after the roll counts. Not recorded within `daySnapshotTimeoutMs`: failure, logged, retried.
  A rejected or same-date roll emits no `DayRolled` and takes none. The first snapshot at or after a
  roll appends `snapshotPosition tradingDate rollPosition` to `<memberDir>/day-snapshots.txt` (fsynced).
  A roll arriving while the previous one is uncovered is a missed day snapshot (WARN, metric); the
  next one catches up. A roll that skips calendar days is one roll.
* Log purge (`log.retainDays` = N > 0, `LogPurger`, every member on its own): purge points are the day
  snapshots of `day-snapshots.txt` that `recording.log` confirms (valid CM and service SNAPSHOT entries
  at that position, recordings present). keep = the (N+1)th newest; the term recording(s) lose whole
  archive segments below keep (`purgeSegments`), snapshot recordings older than keep are deleted
  (`purgeRecording`). The latest snapshot always stays, so recovery is unaffected. The Archive refuses
  while a replay is active (a follower or backup catching up): counted as a failure, retried every
  `purgeIntervalSec`. `recording.log` entries of purged snapshots stay (Aeron only loads the latest);
  `RaftLogReader` drops snapshots and terms whose recording is gone and reports `startPosition() > 0`.
  Purge gate (`purge.requireArchived`, default true; `archived.log` re-read every pass): a term recording's
  start moves only up to `raftCoveredUpTo(its start)` (contiguous union of `raft` lines; a gap stops it),
  still rounded down to a whole segment; a snapshot recording older than keep goes only if the ledger has
  `snapshot <its log position>` when it is a day snapshot (in `day-snapshots.txt`); a periodic or manual snapshot
  needs no line of its own, only `raftCoveredUpTo(its position) >= keep` (rebuilt from the archived day snapshot and log). Held bytes: `lmb_cluster_log_purge_held_bytes` (last pass); one WARN per
  day snapshot listing the held log ranges and snapshot recordings.
* Re-seed (`LogSeeder`, start-up, members > 1): Aeron cannot catch up a member whose log ends before
  the leader's log start (replay and replication fail with INVALID_POSITION forever). Before the CM
  starts the member probes the peers' archives (newest log recording's start); if the highest start is
  past its own log end (away for more than N rolls, or an empty disk) it moves `cluster/` to
  `cluster.replaced/`, purges its old log and snapshot recordings and runs an Aeron `ClusterBackup`
  (source ANY, latest snapshot) into its own cluster dir and Archive until BACKING_UP, then starts the
  CM, which catches up from there. Failed attempts are retried until closed. Its event files are kept;
  events between its old end and the snapshot are TOO_OLD/GAP on this member (served by peers). Its day
  state comes from the seeded snapshot at once (trading date, day start, DAY_START, `day_roll_date`,
  `day_snapshot_date`), and the snapshot is appended to its `day-snapshots.txt` (a purge point) unless an
  entry for that roll exists. Tested: `LogRetentionTest` (equal to the leader's right after the re-seed
  and after the next roll).
* Log-behind watchdog (`log.behindCheckSec`): a member that was running while the peers purged past it
  (partition, or no peer answered the start-up probe) never re-seeds by itself. When its commit position
  stood still over a check and two checks in a row find its log end below the peers' start, it raises
  `lmb_cluster_log_behind_peers` and `ClusterNodeMain` exits with status 3; the supervisor's restart
  re-seeds it.
* A member whose disk was lost restarts from another member's snapshot/log via the normal Aeron
  catch-up, or the re-seed once the peers purged; its event stream then starts after the snapshot
  (TOO_OLD for older events).

Metrics (`lmb_cluster_*`): `day_roll_date`, `day_snapshot_date`, `day_snapshot_timestamp_ms`,
`day_snapshots_missed`, `day_snapshot_failures`, `log_start_position`, `log_bytes_purged`,
`log_purge_failures`, `log_purge_held_bytes`, `purge_held_segments`, `reseeded`, `log_behind_peers`.

Aeron's error handler (member and backup): an `AeronException` of category WARN (an `AeronEvent` /
`ArchiveEvent` such as "onPublicationError ... failed to send response" or "controlSessionId=...
terminated" when an archive client went away) is logged at WARN without a stack trace; errors at ERROR.

Tests: `LogRetentionTest` (once per roll, rejected roll, restart, catch-up after the trigger was off;
retainDays=1 single member moves the log start and restarts; three members: a follower away across two
rolls re-seeds, the watchdog flags a running member behind, an empty-disk member re-seeds, the two
re-seeded members carry the shard without the old leader; a backup down while the log was purged restarts on
fresh directories), replayer `PurgedLogVerifyTest` (all with the purge gate off); `PurgeGateTest` (no ledger:
nothing purged, held metrics; oldest day archived: exactly that prefix goes, its snapshot without a `snapshot`
line stays; a raft gap stops the purge; the archiver catching up releases it to the ungated result; a manual snapshot stays until the
raft log up to keep is archived, then goes without a `snapshot` line);
`ArchiveLedgerTest`.

## 8. Running by hand

```
scripts/lmb-run io.lmb.cluster.ClusterNodeMain -Dlmb.topology=deploy/local/topology.properties -Dlmb.shard.id=0 -Dlmb.member.id=0
scripts/lmb-run io.lmb.cluster.ClusterNodeMain -Dlmb.topology=deploy/local/topology.properties -Dlmb.shard.id=0 -Dlmb.member.id=1
scripts/lmb-run io.lmb.cluster.ClusterBackupMain -Dlmb.topology=deploy/local/topology.properties -Dlmb.shard.id=0
```

Tests: `./mvnw -q -pl cluster-node test`, `./mvnw -q -pl cluster-client test`.

## 9. Known gaps

* Commands accepted into a dead leader's ingress publication before the failure is detected are lost
  (about one flow-control window); the gateway must resubmit with possResend.
* Event segments roll at day start and on service restart only; no rollover by size, so a shard that
  never gets a DayRollover keeps one growing live segment.
* TOO_OLD is surfaced only when every member answered it for the position; a member that is down never
  answers, so a consumer of a degraded shard just keeps retrying (watch `unavailableResponses()`).
* DAY_START from a member rebuilt from a snapshot without its event files, or from a lagging member, may
  resolve to a later or earlier point than the true latest day start (see 5.3).
* `EventStore.append` waits forever if the event recording cannot keep up / never connects (disk full
  stalls the cluster; logged once).
* Archive and client responses use ephemeral ports (firewalls).
* Log purge: `recording.log` keeps the entries of purged snapshots (Aeron's invalidation is not public);
  only tools that look past the latest snapshot see them, and `RaftLogReader` filters them.
* Log purge ignores the followers' positions: a running follower more than N rolls behind is caught by the
  watchdog and restarted (needs a supervisor that restarts on exit status 3), not kept from falling
  behind. The start-up probe skips the check when no peer answers within `seedProbeTimeoutMs`.
* Re-seed: event files are kept but the gap between the old end and the snapshot stays TOO_OLD on that
  member; the old cluster dir is kept once as `cluster.replaced/`. After any restart
  `day_snapshot_timestamp_ms` stays 0 until the next day snapshot (the loaded one has no wall-clock time).
* Under a burst larger than a log term, a slow follower may lose its live log image and catch up through
  the leader's archive about 10 s later (seen in tests with 256 KiB terms on a small machine).
* A member lagging far behind fails a pinned consumer over only via the stall timeout; right after an
  election the client may rehome to a stale leader id once.
* Event index files are not fsynced (validated on start).
* Raft-log reader: no snapshot loading helper; open-term commit position is not known offline.
* Purge gate: a gated member purges only what the archiver of its host confirmed (every profile runs one,
  operations.md 4.11); while it is stopped or failing the member purges nothing and its disk grows (held metrics).
  With the archiver running the disk stays flat (archiver `ArchiveEndToEndTest`, a re-seeded member included).
  Snapshots outside `day-snapshots.txt` (periodic `snapshotIntervalSec` or manual ones) are purged once the archived
  Raft log covers `[e.logPosition, keep)`. Raft coverage must start at or before the member's log recording start
  (a re-seeded member's log starts at a segment base, not at a day snapshot): otherwise its log is held for good.

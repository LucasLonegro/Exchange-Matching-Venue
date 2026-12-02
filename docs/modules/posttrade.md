# posttrade

Post-trade consumers of the shards' event streams (ARCHITECTURE.md 5.5). One process, `io.lmb.posttrade.PostTradeMain`,
runs up to three independent sinks, each on its own `SinkRunner` thread (`io.lmb.api`, in common, shared with the ledger) with its own event stream per shard and its own
durable cursor. A slow or failing sink never stalls the others; a failing sink is closed and reopened from its cursor
after `restartBackoffMs` (the process keeps running).

| Sink | Class | Output | Delivery |
|---|---|---|---|
| `tradestore` | `store.TradeStore` | JDBC: `pt_trade`, `pt_fill`, `pt_cursor`, `pt_gap`, `pt_export_day` (H2 file locally, PostgreSQL in prod); daily files in `lmb-exports` (below) | exactly-once (cursor row in the same transaction; inserts idempotent on (shard_id, event_seq)) |
| `dropcopy` | `dropcopy.DropCopySink` + `dropcopy.DropCopyEngine` | FIX 4.4 ExecutionReports over Artio (acceptor) | per client cursor; see below |
| `surveillance` | `surveillance.SurveillanceSink` | JSON lines file per trading day locally, Kafka topic when `lmb.posttrade.kafka.bootstrap` is set | file: exactly-once; Kafka: at-least-once, dedupe on (shard, eventSeq) |

Missed days: when a sink's cursor is no longer retained (the process was down longer than the event retention), the
runner logs, reopens the shard at `EARLIEST` and calls `onGap(shard, last, first)` before the first retained event
(per-sink `lmb_posttrade_sink_gaps` / `_sink_gap_events`). The trade store inserts `pt_gap(consumer, shard_id,
last_seq, first_seq, detected_ts_ns)` in the transaction of the cursor that moves past it, logs a WARN and counts
`lmb_posttrade_store_gaps`; surveillance writes a Gap record (below). The lost trades are not recovered.

## Trade store: trading date, daily files, retention
- Trading date: every `pt_trade`/`pt_fill` row has `trading_date` (yyyymmdd), the date of the latest `DayRolled` the
  store saw on that shard (0 before the first). It is kept in `pt_cursor.trading_date`, committed with the cursor, so a
  restart continues with it. After a gap that purged a `DayRolled`, rows keep the date of the last one seen until the
  next one.
- Export (`store.TradeExporter`, thread `posttrade-export`, own JDBC connection, never the sink thread; first pass one
  `export.intervalMs` after start). A date D is over once every shard's committed `pt_cursor.trading_date` is later
  than D (the ledger's statement rule: a shard that jumped over D has passed it; a shard that is down holds D back).
  Each pass exports, oldest first, the dates that are over, have rows and are not in `pt_export_day`:
  `trades/<yyyymmdd>/firm-<firmId>.csv.gz` per firm with fills, and `trades/<yyyymmdd>/tape.csv.gz` (always, header
  only if the date has fills but no Trade rows), in bucket `export.bucket` through `ObjectStores.open` (`lmb.s3.*`,
  docs/modules/objectstore.md). `putIfAbsent` with `content-sha256` = SHA-256 of the uncompressed CSV and metadata
  `trading-date`, `rows`; `ALREADY_PRESENT` counts as done, so a re-run is idempotent. Then one
  `pt_export_day(trading_date, trades, fills, firms, exported_ts_ns)` row. Date 0 exports as `trades/00000000/`.
  Dates without rows have no files.
- Store errors (or the database down): WARN, `lmb_posttrade_export_failures_total`, the pass stops (later dates wait, order is
  kept) and the next pass comes after a backoff (1 s doubling to 5 min, then `intervalMs` again). Never a sink failure.
- `CONFLICT` (the key exists with other content): ERROR once per key per process, `lmb_posttrade_export_conflicts_total`,
  the date is not done (retried each pass, its rows are never purged) and the pass goes on with later dates.
- Firm file columns: `time_utc,ts_ns,shard,symbol_id,side,price_cents,quantity,cl_ord_id,exec_id,liquidity`
  (`time_utc` ISO-8601 UTC with nanoseconds, side `B`/`S`, liquidity `M`/`T`/`A`/`N`), ordered by ts_ns, shard,
  eventSeq. Only the firm's own fills: no counterparty firm, session or order. Tape columns:
  `time_utc,ts_ns,symbol_id,price_cents,quantity,aggressor_side,auction` (aggressor `B`/`S`/empty, auction `Y`/`N`),
  every Trade, no firm identifiers. Prices as stored (cents); `\n` line ends; header row first.
- Retention, checked after each export pass: a date is purgeable when its export is done and it is more than
  `retentionDays` calendar days before the latest trading date in the store (max `pt_cursor.trading_date`; not the
  wall clock, so a stopped venue deletes nothing; date 0 is purgeable once exported). `purgeEnabled=true`: its
  `pt_trade`/`pt_fill` rows are deleted, one transaction per date (never `pt_cursor`, `pt_gap`, `pt_export_day`),
  INFO, `lmb_posttrade_store_purged_rows_total`. `false` (default, every profile): INFO once per trading day with the dates
  and row counts that would go, and `lmb_posttrade_store_purgeable_rows`.

## Classes
| Class | Role |
|---|---|
| `PostTradeMain` | process entry: topology, firm/symbol directories, `VenueClients.connect`, READY line, SIGTERM |
| `PostTrade` | one instance, usable in-process: builds the enabled sinks, runners, drop copy engine, metrics endpoint |
| `io.lmb.api.SinkRunner` (common) | thread per sink: polls a stream per shard, drops redeliveries (eventSeq <= cursor), fails the sink on a gap (`onGap` instead when the cursor is purged), restarts it |
| `io.lmb.api.PostTradeSink` (common) | sink SPI: `open` returns the durable cursor per shard, `onEvent`, `doWork`, `close(clean)` |
| `store.TradeExporter` | daily trade files and trade store retention, on its own thread |
| `CursorFile` | key=value + CRC32 checkpoint file, tmp + fsync + atomic rename |
| `PostTradeMetrics` | `lmb_posttrade_*` Prometheus metrics |

## FIX drop copy
- Logon: SenderCompID 1-32 chars `[A-Za-z0-9_.-]` (identifies the client and its cursor), TargetCompID = `compId`,
  Username(553) = firm id and Password(554) = a key of that firm with the `DROP_COPY` scope, checked against the access
  service's directory (polled like the gateways do, docs/modules/access.md); or Username `ALL` with the admin key for a session that receives every firm's reports (disabled when
  no admin key is configured). Ordinary trading keys (TRADE, QUERY) cannot open a drop copy.
- Content: ExecutionReports whose exec type is in `execTypes` (default fills, partial fills, cancels, expiries), mapped
  like the gateway's FIX reports, plus LmbShardID(20001), LmbEventSeq(20002), LmbFirmID(20003), LmbSessionID(20004).
  (LmbShardID, LmbEventSeq) identifies a report. A canceled or expired report names the venue's `CancelReason` in
  Text(58); a self-trade prevention cancel (the incoming order of a firm that would have traded with the firm's own
  resting order) is ExecType(150)=4, Text(58)=`SELF_TRADE`, LeavesQty(151)=0, no ExecRestatementReason(378), and no
  fill is reported for either order.
- Each client has a per-shard cursor (last event offered to it). On logon it catches up from its cursor with a private
  event stream reader, then switches to the live stream. Logon tag LmbResumeFrom(20010) `shard:eventSeq;shard:eventSeq`
  overrides the stored cursor. A new client (cursor 0, shard not in LmbResumeFrom) starts at `DAY_START`: today's
  reports only (cursor set to the day start once the reader resolves it).
- Cursor before the retained events (client offline longer than the event retention, or an old LmbResumeFrom): the
  catch-up reader reports `isTooOld()`; the sink reopens it at `EARLIEST`, accepts the gap, WARNs once and counts
  `lmb_posttrade_dropcopy_cursor_clamped`; that catch-up's reports carry PossResend(97)=Y. The purged reports are lost
  for that client (the trade store still has them).
- Pruning: `seen.<compId>` (epoch ms; updated at logon, logoff, and each checkpoint while online) is kept in
  `dropcopy.ckpt`; clients offline longer than `cursorRetentionDays` are dropped at open and at each checkpoint and
  come back as new clients.
- Resend semantics: cursors are checkpointed in `<dataDir>/dropcopy/dropcopy.ckpt` every `checkpointIntervalMs` and on
  a clean stop. After a clean stop (SIGTERM) a reconnecting client gets exactly the reports after the last one handed to
  Artio: nothing is sent twice. After a crash the cursors can lag by up to one interval; those reports are sent again
  with PossResend(97)=Y (replayed reports of known clients whose event predates the process start). FIX-level
  ResendRequests inside a FIX session are answered by Artio from its archive; Artio keeps sequence numbers across restarts
  unless `deleteLogsOnStart`.
- The engine runs an embedded media driver + Archive under `<dataDir>/dropcopy` (sole library mode); the FixLibrary
  is owned by the engine so a sink restart does not wait for a library timeout.

## Surveillance
One JSON object per ExecutionReport (every exec type) and per Trade; other events only advance the cursor. Every record
starts `{"shard":S,"eventSeq":N,"type":"ExecutionReport"|"Trade","timestampNs":...,"execId":...` followed by the
decoded fields (prices in cents, enum names as strings; a self-trade prevention cancel is
`"execType":"CANCELED"` with `"cancelReason":"SELF_TRADE"` and no Trade record). Purged events leave
`{"shard":S,"eventSeq":first-1,"type":"Gap","fromSeq":last+1,"toSeq":first-1}` (file and Kafka; its eventSeq is a lost
event, so it is unique and moves the cursor).

File mode: one file per trading day, `<stem>-<yyyymmdd>.jsonl` next to `lmb.posttrade.surveillance.file`
(`<stem>.jsonl`; `00000000` before the first DayRolled). The first DayRolled to a date later than the current file's
switches: the current file is flushed and fsynced, the next is written as `.tmp` with one
`{"shard":S,"eventSeq":N,"type":"DayFile","tradingDate":D}` line per shard (N = last eventSeq seen, records or not),
fsynced and renamed. DayFile lines are cursor markers, not events. A lagging shard's records go into the newest file.
The newest file is the cursor: on start a leftover `.tmp` is deleted, a torn last line is truncated and the largest
eventSeq per shard in that file only is the resume point, so older files can be archived or deleted. Flush = write +
fsync every `checkpointIntervalMs`. Kafka mode: key = shard id, idempotent producer, acks=all; the cursor
(`<dataDir>/surveillance-kafka.ckpt`) moves only after a successful `flush()`; no day files, no DayFile records.

## Configuration
Every key: system property / environment, then the topology file, then the default. `<dataDir>` =
`lmb.data.dir/posttrade/<instance>`.

| Key | Default | Meaning |
|---|---|---|
| `lmb.instance.id` | 0 | instance |
| `lmb.posttrade.bindHost` | `0.0.0.0` | FIX acceptor and metrics bind address |
| `lmb.posttrade.metricsPort` | 9810 (+ instance) | Prometheus `/metrics`; 0 or less disables |
| `lmb.posttrade.pollLimit` | 256 | events per shard per runner poll |
| `lmb.posttrade.restartBackoffMs` | 1000 | wait before reopening a failed sink |
| `lmb.posttrade.tradestore.enabled` | true | |
| `lmb.posttrade.db.url` | `jdbc:h2:file:<dataDir>/tradestore;MODE=PostgreSQL` | JDBC URL (PostgreSQL in prod); an H2 URL gets `DB_CLOSE_ON_EXIT=FALSE` so the final commit at SIGTERM runs before H2 closes |
| `lmb.posttrade.db.user` / `.password` | `sa` / empty | |
| `lmb.posttrade.tradestore.commitIntervalMs` | 100 | |
| `lmb.posttrade.tradestore.commitBatch` | 1000 | |
| `lmb.posttrade.tradestore.retentionDays` | 30 | calendar days kept before the latest trading date |
| `lmb.posttrade.tradestore.purgeEnabled` | false | delete purgeable dates; false = report only |
| `lmb.posttrade.export.enabled` | false | daily trade files |
| `lmb.posttrade.export.bucket` | `lmb-exports` | |
| `lmb.posttrade.export.intervalMs` | 60000 | export/retention pass interval |
| `lmb.s3.*` | see objectstore.md | object store (`lmb.s3.localDir` = local directory instead of S3) |
| `lmb.posttrade.dropcopy.enabled` | true | |
| `lmb.posttrade.access.url` | none (required) | access service directory (`http://host:9760`) |
| `lmb.symbols.url`, `.token`, `.pollMs` | every control plane instance, `lmb-local-symbols`, 5000 | the control plane's symbol directory, for the drop copy's tickers; `PostTradeMain` waits for a first snapshot (or its cache, `<dataDir>/symbol-directory.json`) |
| `lmb.posttrade.access.token` | `lmb-local-access` | the directory's bearer token |
| `lmb.posttrade.access.pollMs` | 2000 | |
| `lmb.posttrade.dropCopyFixPort` | 9800 (+ instance) | FIX acceptor port |
| `lmb.posttrade.dropcopy.compId` | `LMB` | our CompID (client's TargetCompID) |
| `lmb.posttrade.dropcopy.adminKey` | none | password of the `ALL` session; none = no ALL session |
| `lmb.posttrade.dropcopy.execTypes` | `PARTIAL_FILL,FILL,CANCELED,EXPIRED` | SBE ExecType names to send |
| `lmb.posttrade.dropcopy.termBufferLength` | 262144 | embedded driver term length |
| `lmb.posttrade.dropcopy.deleteLogsOnStart` | false | wipe Artio logs and archive (resets FIX sequence numbers) |
| `lmb.posttrade.dropcopy.checkpointIntervalMs` | 1000 | |
| `lmb.posttrade.dropcopy.cursorRetentionDays` | 30 | offline clients older than this are pruned; <= 0 never |
| `lmb.posttrade.surveillance.enabled` | true | |
| `lmb.posttrade.kafka.bootstrap` | none | Kafka bootstrap servers; none = JSON lines file |
| `lmb.posttrade.surveillance.topic` | `lmb.surveillance` | |
| `lmb.posttrade.surveillance.file` | `<dataDir>/surveillance.jsonl` | stem of the day files `surveillance-<yyyymmdd>.jsonl` |
| `lmb.posttrade.surveillance.checkpointIntervalMs` | 1000 | flush / fsync / Kafka cursor interval |
| `lmb.posttrade.surveillance.gzipDays` | 0 | gzip closed `surveillance-<yyyymmdd>.jsonl` files older than this many days on start and day roll (0 = disabled) |
| `lmb.posttrade.surveillance.keepDays` | 0 | delete `.jsonl.gz` files older than this many days on start and day roll (0 = disabled) |

## Metrics (trade store export and retention)
`lmb_posttrade_export_failures_total` (failed passes), `_export_conflicts_total`, `_export_files_total` (uploaded), `_export_last_date`
(yyyymmdd), `_export_pending_days` (over, not exported), `lmb_posttrade_store_purged_rows_total`,
`lmb_posttrade_store_purgeable_rows` (with `purgeEnabled=false`).

## Running
`java -cp <classpath> -Dlmb.topology=<file> -Dlmb.instance.id=0 io.lmb.posttrade.PostTradeMain`. Prints
`LMB_READY posttrade <instance>` once every enabled sink has caught up with every shard. SIGTERM: runners stop and
close their sinks cleanly (final commit, checkpoint, FIX logouts), then the FIX engine, metrics server and venue
connection.

## Tests
`./mvnw -q -pl posttrade test` (28 tests, no Docker or network): TradeStoreTest 8 (incl. a purged range: one `pt_gap`
row, not repeated after a restart), TradeExportTest 5 (H2 + FileObjectStore: trading date stamped and kept across a
restart, a shard that never rolled stays at 0; a date exported only once every shard passed it, firm file without
counterparty, tape without firms; idempotent re-run and CONFLICT; store down then back with a failure inside a day:
catch-up in date order; retention off reports only, on deletes only exported dates more than `retentionDays` before
the latest trading date), CursorFileTest 1,
DropCopySinkTest 8 (per-firm/ALL filtering over a real FIX initiator, catch-up then live, refused logons, clean restart
without resend, SELF_TRADE cancel in Text(58), firm logons needing the DROP_COPY scope), SurveillanceSinkTest 5 (record
content, recovery from lost and torn writes with redelivery, SELF_TRADE cancel record, Gap record not repeated after a
restart, day-file switch at DayRolled with a lagging shard, restart mid-day from the newest file with the old one
deleted, live switch),
PostTradeTest 1 (local profile end to end: READY line, metrics endpoint, restart on the same data dir without duplicates,
the daily export of date 0 to `lmb.s3.localDir` after both shards rolled).
Ports: drop copy tests FIX 27000-27049, PostTradeTest FIX 27050-27089 and metrics 27150-27189 (test ports stay below the kernel ephemeral range, 32768+).

## Known gaps
- Kafka output is untested (no broker in tests); `lmb_posttrade_surveillance_errors` is never incremented (failures show
  as sink restarts).
- The crash path of the drop copy (PossResend=Y on replays) is implemented but not covered by a test.
- Catch-up switches to live when a client's reader reaches the runner's position; under a sustained rate higher than one
  reader poll per loop it can lag behind for a while (it does not lose reports).
- A drop copy session is authenticated at logon only: revoking its key does not end a connected session.
- Drop copy: a clamped client silently misses the purged reports (only WARN + counter; no FIX-level notice).
- The newest surveillance day file is scanned fully on start (one day). Closed day files are only pruned or archived when `gzipDays` / `keepDays` are positive.
- The file date comes only from DayRolled events: after a gap that purged the DayRolled, records stay in the previous
  day's file until the next roll.
- `PostTradeMain` is not tested as a separate process (SIGTERM); its ready logic is tested in-process.
- No ClickHouse loader (listed in ARCHITECTURE.md 5.5); schema migration has no cross-instance lock.
- Daily files: presigned download URLs for clients are not done. The exporter does not migrate the schema: its passes
  fail (WARN, counted) until the trade store sink has opened once. A shard added later (no `pt_cursor` row yet) is not
  seen by the "date is over" rule until the store opens with it; a shard that stops rolling holds every later export
  (and so retention) back. A date's rows written after a gap that purged its `DayRolled` are filed under the
  previous date. Two instances on one database export the same files (idempotent) with their own cursors.
- Retention never deletes the export files; `pt_export_day` rows are kept.

# ledger

The venue's books and records after the trade: per firm cash, positions, average cost, and realised and
unrealised PnL, every position marked to the official close each night, and a daily statement per firm. It
plays the clearing house's part. The exchange matches orders and publishes trades and the official close;
the ledger values positions at that close. It never sees any other notion of value. It is not part of
the matcher or the cluster: it is one more consumer of the shards' event streams, like the post-trade sinks.
It has no leaderboard and no scoring.

One process, `io.lmb.ledger.LedgerMain`, runs one `LedgerSink` on the shared `io.lmb.api.SinkRunner`
(common). The runner keeps its own event stream reader per shard, drops redeliveries (eventSeq <= cursor),
fails on a gap and reopens from the durable cursor after a failure.

## Inputs
Only the event stream. The ledger never reads the control plane, its database or the CSV files.

| Event | Effect |
|---|---|
| `Trade` | one fill for each side: the buyer buys, the seller sells `quantity` at `price` (one record per match, both firms) |
| `ClosingPrice` | the symbol's close for the current trading day; the last one before `DayRolled` is the official close |
| `DayRolled` | the shard's trading day ends: its positions are marked and written as statement lines; the day's counters reset |
| `SymbolDefined` | ticker, shard and removal of the symbol |
| `PositionCarried` | in a day-start header (after `DayRolled`, up to the rollover's `CommandApplied`): the matcher's position, reconciled (below) |
| `RiskLimitApplied` | the firm exists (it gets statements, with or without trades) |

The first `DayRollover` of a shard starts its first trading day and ends none (the venue's date is 0 before
it). Anything traded before it is carried into that day: it shows as bought or sold that day, from an
opening position of 0.

## Accounting (`Position`)
- Average cost method, amounts in integer cents, quantities in shares, exact arithmetic (an overflow throws
  and the sink restarts on the same event, so it is loud and never wraps). `cost_basis` is the signed cost of
  the open quantity: positive long, negative short, 0 flat.
- A fill that opens or adds to the position adds its notional to the cost basis. A fill that reduces it
  removes `cost_basis * closed / |quantity|` (truncated toward zero; the remainder goes with the last
  shares) and realises the difference to its notional. A fill that crosses zero closes everything, then
  opens the rest at its price.
- `cash` is the cumulative trade settlement (+ sells, - buys). Invariant: `cash = realised_pnl - cost_basis`,
  so `cash + market_value = realised + unrealised` to the cent at any mark. Across firms everything sums to 0
  (the venue charges no fees).
- Mark: the official close. Source `AUCTION`, `LAST_TRADE` or `PREVIOUS_CLOSE` as the venue reports it;
  `PREVIOUS_MARK` for a removed symbol (it has no close any more); `NONE` when no price was ever established.
  A position without a mark is valued at cost (unrealised 0). It cannot hold shares in practice, since a
  position only comes from a trade, and a trade sets the close.
- `pnl_day` = day's cash flow + market value at today's mark - market value at the previous mark. It equals
  the change in equity, and it also equals realised today + the change in unrealised.

## Day-start reconciliation
At each shard's day start the header's `PositionCarried` events are the matcher's positions in that shard's
symbols (REMOVED symbols included). Every ledger position of those symbols is compared with them (absent = 0).
A difference outside a gap is logged (WARN), counted (`lmb_ledger_reconciliation_mismatches`) and written to
`ledger_reconciliation` (`adjusted` = false); the ledger keeps its own quantity (a difference is a bug to look at).
No commit falls inside a header, so a restart never resumes in the middle of one.

## Gaps (cursor older than the retained stream)
`SinkRunner` sees the reader's `isTooOld()`, logs once, reopens the shard at `EARLIEST` and calls
`PostTradeSink.onGap` before the first retained event (`lmb_ledger_gaps`, `lmb_ledger_gap_events`). The ledger:
- closes the day it was in with what it saw: its lines are written, noted `GAP`;
- writes a `ledger_gap` row (shard, last_seq, first_seq, last_trading_date; first_trading_date and
  adopted_event_seq filled later), in the same transaction as the cursor;
- the shard's trading date is unknown (`ledger_cursor.date_known` false) until an event tells it
  (`PositionCarried`, `ClosingPrice` or `DayRolled`); until then the shard holds back statements after the
  last known date;
- at the first day start it sees (a header after a `DayRolled`, or the retained stream starting with a header,
  which is what segment retention leaves: the `DayRolled` itself is purged with its segment) it adopts the
  matcher's positions: `Position.adjust` books each difference like a fill at the last known mark **without cash**
  (`adjustment`, `adjustment_qty` / `adjustment_value` on the day's line, note `ADJUSTED`); rows in
  `ledger_reconciliation` with `adjusted` = true (`lmb_ledger_adjusted_positions`). Resumed inside a day: that day
  gets no lines, adoption at the next day start.
- Cash, trades and PnL of the lost events are unknown and not included. Every statement whose date lies in a
  gap's range (last_trading_date .. first_trading_date) has `gap` = true, and its directory a `gaps.txt` saying so.
- Invariant with adjustments: `cash = realised_pnl - cost_basis + adjustment`; `equity = realised + unrealised +
  adjustments`; `pnl_day` = change in equity - `adjustment_day`.

## Daily statements
- At a shard's `DayRolled` every position in its symbols gets a `ledger_daily_position` line for the day
  that ended, flat positions included (they still carry cash).
- A firm's statement for date D is the sum of its lines for D. Rule: D is complete once every shard's current
  trading date is later than D (a shard that skipped D, or jumped over it with one DayRollover, has). Dates
  nobody ended get no statement. A shard that is down holds back completion only while it is down (its date
  stays put): `lmb_ledger_statement_dates_waiting{shard}` counts the pending dates it holds back, and the log
  says `statements for trading date D wait on shard(s) N` when that set changes. A firm has statements from the
  earliest trading date on which any shard saw it. Firm statements are in `ledger_statement`, and
  `ledger_statement_day` records the dates that are done.
- A shard that rolled past D without trading it (down that day) gets its lines of its previous ended date
  carried into D (no flows, `pnl_day` 0, note `CARRIED`; `lmb_ledger_carried_lines`), except inside a gap.
- Files: `<statementsDir>/<yyyymmdd>/summary.csv` (one line per firm) and `firm-<id>.csv` (the firm's
  lines with `avg_cost`, in cents with 4 decimals). A date's directory is written as `<date>.tmp` and
  renamed into place. Missing directories are rebuilt from the database at the next start, so the files
  are a rendering, not a record. They are what the overnight S3 upload should pick up.
- Intraday the current state is in `ledger_position` (with today's running totals). Unrealised against the
  last close is `quantity * ledger_symbol.mark_price - cost_basis`.

## Exactly-once and determinism
The whole state is in memory and loaded at `open`. Each commit writes the changed rows together with the
per-shard cursors and trading dates in one transaction. A commit happens every `commitIntervalMs` or
`commitBatch` events. A failure rolls back and the runner reopens from the committed cursors, so the
database always holds the state after a prefix of each shard's stream. A position depends only on the
stream of its symbol's shard, and a statement only on final lines and a firm set that is final by then.
So the result does not depend on how the shards' streams interleave or where restarts fall. The test
`restartsFailuresAndRedeliveryGiveTheSameLedgerAsOneCleanRun` checks this table by table, with failures
injected and every stream rewound at each reopen.

## Tables (`ledger_schema.sql`, applied at every start, `CREATE TABLE IF NOT EXISTS`)
`ledger_cursor` (shard, event_seq, trading_date, date_known), `ledger_gap`, `ledger_reconciliation`,
`ledger_firm`, `ledger_symbol` (current close and last official mark), `ledger_position` (with `adjustment`),
`ledger_day` (shard days ended), `ledger_daily_position` (with `adjustment_qty`, `adjustment_value`, `note`),
`ledger_statement` (with `adjustment_day`, `gap`), `ledger_statement_day` (with `gap`). Files: summary.csv
gains `adjustment_day,gap`, firm-*.csv `adjustment_qty,adjustment_value,note`. In production they live in the control plane's PostgreSQL. The
ledger touches only its own `ledger_*` tables and must be their only writer: run exactly one instance.

## Configuration
Every key: system property / environment, then the topology file, then the default. `<dataDir>` =
`lmb.data.dir/ledger/<instance>`.

| Key | Default | Meaning |
|---|---|---|
| `lmb.instance.id` | 0 | instance |
| `lmb.ledger.db.url` | `jdbc:h2:file:<dataDir>/ledger;MODE=PostgreSQL` | JDBC URL (PostgreSQL in prod); an H2 URL gets `DB_CLOSE_ON_EXIT=FALSE` so the final commit at SIGTERM runs before H2 closes |
| `lmb.ledger.db.user` / `.password` | `sa` / empty | |
| `lmb.ledger.statementsDir` | `<dataDir>/statements` | statement files |
| `lmb.ledger.commitIntervalMs` | 100 | |
| `lmb.ledger.commitBatch` | 1000 | events per transaction at most |
| `lmb.ledger.pollLimit` | 256 | events per shard per poll |
| `lmb.ledger.restartBackoffMs` | 1000 | wait before reopening after a failure |
| `lmb.ledger.metricsPort` | 9820 (+ instance) | Prometheus `/metrics` (`lmb_ledger_*`); 0 or less disables |
| `lmb.ledger.bindHost` | `0.0.0.0` | metrics bind address |

Alerts (`deploy/monitoring`, thresholds in `slo-*.env`):
- `LmbLedgerLag`: the shard's last eventSeq minus the ledger's, above `LEDGER_LAG_EVENTS` for 5 min.
- `LmbLedgerRestarting`: more than `LEDGER_RESTARTS_15M` restarts in 15 min. The database is down, or the
  ledger is stuck on an event it cannot apply.
- `LmbLedgerNotOpen`: the process is up but the sink is closed for `LEDGER_DOWN_FOR`.
- `LmbLedgerStatementsLate`: `lmb_ledger_pending_statement_dates > 0` for `LEDGER_STATEMENTS_LATE_FOR`. Some
  shard has ended a date the others have not, so its statements wait (`lmb_ledger_statement_dates_waiting{shard}`).
- `LmbLedgerGap`: `lmb_ledger_gaps` rose in the last 24 h. Events were purged before the ledger read them; the
  day's statements are marked `gap` and the range is in `gaps.txt` (operations.md 4.10).
- `LmbLedgerReconciliationMismatch`: outside a gap, a ledger position differs from the matcher's `PositionCarried`
  at a day start (`lmb_ledger_reconciliation_mismatches`, `ledger_reconciliation` with `adjusted` = false). The
  ledger keeps its own quantity: a bug to look at.
- A dead process is caught by `LmbTargetDown`.

Locally `scripts/local-up.sh` starts `ledger-0` after post-trade (`--no-ledger` to skip; `--minimal` skips
it). It prints `LMB_READY ledger 0` once it has caught up with every shard. `--full` points it at the
docker-compose PostgreSQL.

## Tests
`PositionTest`: average cost, partial closes, shorts, crossing zero, the truncation remainder, the
cash/realised/cost invariant over random fills, the daily close, exact arithmetic. `LedgerSinkTest` uses
the real matcher on two shards in `InMemoryVenue`. It checks:
- marks at the official close, and that statements wait for every shard;
- positions carried over, with `pnl_day` equal to the change in equity and the zero-sum totals;
- the statement file contents, and that they are rebuilt;
- restarts, failures and redelivery against one clean run (gap and reconciliation tables included);
- a purged cursor: gap row, GAP lines, adoption from a retained header without DayRolled, ADJUSTED line and
  flagged statements, `gaps.txt`; a gap ending inside a day; a reconciliation mismatch reported, not adjusted;
- dates jumping (D1 to D4, a weekend) with one shard down over several rolls, statements waiting on it, carried
  lines, no statement for dates nobody traded.

## Known gaps
- No deposits, withdrawals or fees: cash is trade settlement only, starting at 0.
- No accounts below the firm: `Trade` carries firms, not accounts.
- After a gap, the adjustment is valued at the last mark the ledger knew (the closes of the lost days are
  gone). A retained stream that starts with a rejected DayRollover's tail would be taken for a header (not
  possible with segment retention, which always starts at a header).
- A shard whose date is unknown after a gap and that has no non-removed symbol ends that day without lines.

- The schema is tested on H2 (PostgreSQL mode) only.
- Statement files are not uploaded anywhere yet (see the overnight S3 plan).

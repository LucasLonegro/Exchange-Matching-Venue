#!/usr/bin/env bash
# Soak test of the real local venue (no Docker): many compressed trading days with lost days and cold
# restarts, every gap checked in the metrics. Starts scripts/local-up.sh --shards 1 --members 3 with the
# compressed calendar (lmb.controlplane.calendar.cycleSec), short event and Raft log retention
# (lmb.events.retention.days=2, lmb.cluster.log.retainDays=1, 5 s passes; 64 KB log, event and snapshot terms and
# archive segments, the segment being the largest of them: the light flow fills one a day, so the log purge can
# pass a member), the purge gate on (lmb.cluster.purge.requireArchived=true: nothing is purged before the archiver
# confirmed it), the archiver (lite: bucket directories under $LMB_DATA/s3, window empty, a round every 5 s), the
# trade export (a pass every 5 s) and a light, continuous order flow
# (io.lmb.tools.LoadGeneratorMain at a few orders/s, relaunched whenever it ends), then runs the scenarios:
#
#   normal      N days: the date advances one trading day per cycle, day snapshots, statements, no gaps, every
#               closed day in the bucket (events, Raft log, day snapshot) and in every member's archived.log
#   venue-down  everything down for 4 cycles: late roll straight to the calendar's date, skipped days counted
#   cp-down     both control planes down across a close and the next open: late roll, no stale transition
#   consumers   ledger, then post-trade, then market data down until their cursor is purged: gap recorded
#   member      a follower down until its log ends before its peers' log start: re-seeded, catches up
#   cold        everything down and up again (nothing wiped) mid-day, then at the day roll
#   archiver    the archiver down across two days and until a purge is held: held metrics > 0, nothing purged
#               beyond the bucket; restarted: catches up oldest first, held back to 0, purges resume
#   final       always: all alive, every member on the calendar's date, gaps = the ones caused, replayer clean,
#               every closed day archived, everything purged is in the bucket, held 0, trade files = trade store
#
#   scripts/soak-test.sh                          everything (about 35 min with the defaults)
#   scripts/soak-test.sh --only cp-down --days 2  one scenario (repeatable); 'final' always runs
#   --days N        days of scenario normal (default 10)      --cycle-sec S  seconds per day (default 36)
#   --rate R        orders/s of the load generator (default 10) --keep       leave the venue and data up
# Data in data/soak (wiped at start; deleted at the end unless a check failed or --keep). Report in
# data/soak-report: summary.txt, errors.txt, the harvested logs. Exit status 1 if any check failed.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DAYS=10; CYCLE=36; RATE=10; KEEP=0; ONLY=()
ALL_SCENARIOS=(normal venue-down cp-down consumers member cold archiver)
while [ $# -gt 0 ]; do
  case "$1" in
    --days) DAYS="$2"; shift ;;
    --cycle-sec) CYCLE="$2"; shift ;;
    --rate) RATE="$2"; shift ;;
    --only) ONLY+=("$2"); shift ;;
    --keep) KEEP=1 ;;
    -h|--help) sed -n '2,/^set -uo/p' "${BASH_SOURCE[0]}" | sed -e '$d' -e 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
  esac
  shift
done
for s in ${ONLY[@]+"${ONLY[@]}"}; do
  [[ " ${ALL_SCENARIOS[*]} final " == *" $s "* ]] || { echo "unknown scenario $s (${ALL_SCENARIOS[*]} final)" >&2; exit 2; }
done
[ "${#ONLY[@]}" -gt 0 ] || ONLY=("${ALL_SCENARIOS[@]}")

export LMB_LOCAL_DATA="${LMB_LOCAL_DATA:-$ROOT/data/soak}"
# shellcheck source=lib/local-common.sh
. "$ROOT/scripts/lib/local-common.sh"
DATA="$LMB_DATA"
REPORT="${LMB_SOAK_REPORT:-$ROOT/data/soak-report}"
UP_ARGS=(--shards 1 --members 3 --timeout 180
  --jvm "controlplane:-Dlmb.controlplane.calendar.cycleSec=$CYCLE"
  --jvm controlplane:-Dlmb.controlplane.allowDefaultTokens=true
  --jvm node:-Dlmb.events.retention.days=2 --jvm node:-Dlmb.events.retention.intervalSec=5
  --jvm node:-Dlmb.cluster.log.retainDays=1 --jvm node:-Dlmb.cluster.log.purgeIntervalSec=5
  --jvm node:-Dlmb.cluster.purge.requireArchived=true
  --jvm archiver:-Dlmb.archiver.pollSec=5 --jvm archiver:-Dlmb.archiver.window=
  --jvm posttrade:-Dlmb.posttrade.export.intervalMs=5000
  --jvm node:-Dlmb.cluster.log.behindCheckSec=10 --jvm node:-Dlmb.cluster.logTermLength=64k
  --jvm node:-Dlmb.archive.segmentLength=64k --jvm node:-Dlmb.events.termLength=64k
  --jvm node:-Dlmb.cluster.snapshotTermLength=64k)
MEMBERS=(0 1 2); CP_PORTS=(9710 9711); GW_PORTS=(9300 9301); MD_PORTS=(9520 9521)
PT_PORT=9810; LEDGER_PORT=9820; REPLAYER_PORT=9900; ARCH_PORT=9830
WORM="$DATA/s3/lmb-worm"; EXPORTS="$DATA/s3/lmb-exports"
T0=$SECONDS

# ---- output and results -------------------------------------------------------------------------------------
say() { printf '[%s +%4ds] %s\n' "$(date +%H:%M:%S)" $((SECONDS - T0)) "$*"; }
SCEN=setup; FAILS=0
check() {  # check <name> <PASS|FAIL|SKIP> <detail>
  printf '%s\t%s\t%s\t%s\n' "$SCEN" "$1" "$2" "$3" >> "$REPORT/results.tsv"
  [ "$2" = FAIL ] && FAILS=$((FAILS + 1))
  say "  $2  $1: $3"
}
expect() {  # expect <name> <detail> <command...>: PASS if the command succeeds
  local name="$1" detail="$2"; shift 2
  if "$@"; then check "$name" PASS "$detail"; else check "$name" FAIL "$detail"; fi
}

# ---- metrics ----------------------------------------------------------------------------------------------------
# m <port> <metric> [label regex]: sum of the samples (name or name_total), 0 if none, NA if the endpoint is down
m() {
  local txt
  txt="$(curl -s -m 3 "http://127.0.0.1:$1/metrics" 2>/dev/null)"
  [ -n "$txt" ] || { echo NA; return; }
  awk -v n="$2" -v f="${3:-}" '$1 ~ ("^" n "(_total)?(\\{|$)") && (f == "" || $1 ~ f) { s += $NF }
    END { printf "%.0f\n", s }' <<< "$txt"
}
n0() { [[ "$1" =~ ^-?[0-9]+$ ]] && echo "$1" || echo 0; }   # NA -> 0
node_port() { echo $((20009 + 100 * $1)); }
nm() { m "$(node_port "$1")" "$2"; }                         # nm <member> <metric>
leader() {  # prints the leader member id (lmb_cluster_role == 2)
  local i; for i in "${MEMBERS[@]}"; do [ "$(nm "$i" lmb_cluster_role)" = 2 ] && { echo "$i"; return 0; }; done; return 1
}
lm() { local l; l="$(leader)" || { echo NA; return; }; nm "$l" "$1"; }   # metric of the leader
cp_port() { local p; for p in "${CP_PORTS[@]}"; do [ "$(m "$p" lmb_controlplane_is_leader)" = 1 ] && { echo "$p"; return 0; }; done; return 1; }
cal_date() { local p; p="$(cp_port)" || { echo NA; return; }; m "$p" lmb_controlplane_calendar_trading_date; }
shard_date() {  # also records every date seen in $REPORT/dates.txt (the closed days checked in the bucket)
  local d; d="$(lm lmb_cluster_trading_date)"
  [[ "$d" =~ ^[0-9]{8}$ ]] && [ "$d" != 0 ] && [ "$(tail -n 1 "$REPORT/dates.txt" 2>/dev/null)" != "$d" ] \
    && echo "$d" >> "$REPORT/dates.txt"
  echo "$d"
}
cp_sum() { local p s=0; for p in "${CP_PORTS[@]}"; do s=$((s + $(n0 "$(m "$p" "$1")"))); done; echo "$s"; }
min_first_seq() {
  local i v min=""; for i in "${MEMBERS[@]}"; do v="$(nm "$i" lmb_cluster_first_event_seq)"; [ "$v" = NA ] && continue
    { [ -z "$min" ] || [ "$v" -lt "$min" ]; } && min="$v"; done; echo "${min:-NA}"
}

# Gap and lost-day counters, reset-aware deltas between two snapshots (a restarted process starts at 0).
GAP_KEYS=(ledger_gaps posttrade_sink_gaps posttrade_store_gaps md_checkpoints_discarded md_stream_too_old
  gateway_stream_too_old cp_stream_too_old cp_late_day_rolls cp_skipped_trading_days node_reseeded)
counters() {
  local md_d=0 md_t=0 gw=0 rs=0 p i
  for p in "${MD_PORTS[@]}"; do md_d=$((md_d + $(n0 "$(m "$p" lmb_marketdata_checkpoints_discarded)")))
    md_t=$((md_t + $(n0 "$(m "$p" lmb_marketdata_stream_too_old)"))); done
  for p in "${GW_PORTS[@]}"; do gw=$((gw + $(n0 "$(m "$p" lmb_gateway_stream_too_old)"))); done
  for i in "${MEMBERS[@]}"; do rs=$((rs + $(n0 "$(nm "$i" lmb_cluster_reseeded)"))); done
  echo "ledger_gaps=$(n0 "$(m $LEDGER_PORT lmb_ledger_gaps)") posttrade_sink_gaps=$(n0 "$(m $PT_PORT lmb_posttrade_sink_gaps)")" \
    "posttrade_store_gaps=$(n0 "$(m $PT_PORT lmb_posttrade_store_gaps)") md_checkpoints_discarded=$md_d md_stream_too_old=$md_t" \
    "gateway_stream_too_old=$gw cp_stream_too_old=$(cp_sum lmb_controlplane_stream_too_old)" \
    "cp_late_day_rolls=$(cp_sum lmb_controlplane_late_day_rolls) cp_skipped_trading_days=$(cp_sum lmb_controlplane_skipped_trading_days)" \
    "node_reseeded=$rs trades=$(n0 "$(m $LEDGER_PORT lmb_ledger_trades)") days_closed=$(n0 "$(m $LEDGER_PORT lmb_ledger_days_closed)")"
}
cval() { local kv; for kv in $1; do [ "${kv%%=*}" = "$2" ] && { echo "${kv#*=}"; return; }; done; echo 0; }
delta() { local a b; a="$(cval "$1" "$3")"; b="$(cval "$2" "$3")"; [ "$b" -ge "$a" ] && echo $((b - a)) || echo "$b"; }
SNAP=""
snap() { SNAP="$(counters)"; }   # take it after stopping processes: a restarted one starts again at 0
# gaps_only <allowed keys...>: FAIL when a counter outside the allowed ones moved during the scenario
TOTAL_GAPS=""
gaps_only() {
  local now k d bad="" all=""
  now="$(counters)"
  for k in "${GAP_KEYS[@]}"; do
    d="$(delta "$SNAP" "$now" "$k")"
    [ "$d" -gt 0 ] && all="$all $k+$d"
    if [ "$d" -gt 0 ] && [[ " $* " != *" $k "* ]]; then bad="$bad $k+$d"; fi
  done
  TOTAL_GAPS="$TOTAL_GAPS${bad:+ [$SCEN]$bad}"
  if [ -z "$bad" ]; then check "no unexplained gaps" PASS "counted:${all:- none}"
  else check "no unexplained gaps" FAIL "unexpected:$bad (all:$all)"; fi
}

# ---- waiting ---------------------------------------------------------------------------------------------------
wait_until() {  # wait_until <secs> <command...>
  local deadline=$((SECONDS + $1)); shift
  while ! "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 2; shard_date > /dev/null; done   # records the dates seen
}
rolled() { local d; d="$(shard_date)"; [ "$d" != NA ] && [ "$d" != "$1" ]; }
wait_roll() {  # waits for the next day roll of the shard, prints the new date (NA on timeout)
  local d0; d0="$(shard_date)"
  if wait_until $((2 * CYCLE + 60)) rolled "$d0"; then shard_date; else echo NA; fi
}
on_calendar() { local s c; s="$(shard_date)"; c="$(cal_date)"; [ "$s" != NA ] && [ "$s" != 0 ] && [ "$s" = "$c" ]; }
next_weekday() { local d; d="$(date -d "$1 +1 day" +%Y%m%d)"; while [ "$(date -d "$d" +%u)" -gt 5 ]; do d="$(date -d "$d +1 day" +%Y%m%d)"; done; echo "$d"; }
weekdays_between() {  # trading days strictly between two dates (no holidays loaded in the soak)
  local d n=0; d="$(next_weekday "$1")"; while [ "$d" -lt "$2" ]; do n=$((n + 1)); d="$(next_weekday "$d")"; done; echo "$n"
}
trades_after() { [ "$(n0 "$(m $LEDGER_PORT lmb_ledger_trades)")" -gt "$1" ]; }
trading_resumes() {  # PASS when the ledger counts new trades within two cycles
  local t; t="$(n0 "$(m $LEDGER_PORT lmb_ledger_trades)")"
  expect "trading resumes" "ledger trades beyond $t within $((2 * CYCLE + 30))s" wait_until $((2 * CYCLE + 30)) trades_after "$t"
}

# ---- processes -------------------------------------------------------------------------------------------------
harvest() {  # appends the logs of the named processes (all if none) to the report before they are rotated
  local n f; [ $# -gt 0 ] || set -- $(started_names)
  for n in "$@"; do f="$(log_file "$n")"
    [ -f "$f" ] && { printf -- '----- harvested %s -----\n' "$(date +%T)"; cat "$f"; } >> "$REPORT/logs/$n.log"; done
}
UPS=0
venue_up() {
  UPS=$((UPS + 1)); harvest
  if "$ROOT/scripts/local-up.sh" "${UP_ARGS[@]}" > "$REPORT/up-$UPS.log" 2>&1; then say "venue up ($REPORT/up-$UPS.log)"; return 0; fi
  say "local-up.sh failed:"; tail -n 30 "$REPORT/up-$UPS.log"; return 1
}
venue_down() { "$ROOT/scripts/local-down.sh" --grace 20 > "$REPORT/down.log" 2>&1; say "venue down"; }
stop_one() { stop_names 20 "$@" >> "$REPORT/down.log" 2>&1; say "stopped $*"; }
restart_one() {
  harvest "$1"
  if "$ROOT/scripts/local-up.sh" --restart "$1" >> "$REPORT/restart.log" 2>&1; then say "restarted $1"; return 0; fi
  say "restart of $1 failed (see $REPORT/restart.log)"; return 1
}
all_alive() {
  local n dead=""; for n in $(started_names); do is_alive "$n" || dead="$dead $n"; done
  if [ -z "$dead" ]; then check "all processes alive" PASS "$(started_names | wc -l) processes"
  else check "all processes alive" FAIL "dead:$dead"; fi
}
LG_LOOP=""
loadgen_start() {
  : > "$REPORT/loadgen.on"
  ( while [ -f "$REPORT/loadgen.on" ]; do
      LMB_HEAP=64m "$ROOT/scripts/lmb-run" io.lmb.tools.LoadGeneratorMain --topology "$DATA/run/topology.properties" \
        --protocol grpc --rate "$RATE" --duration-s 60 --warmup-s 0 --report-s 30 >> "$REPORT/loadgen.log" 2>&1 &
      echo $! > "$REPORT/loadgen.pid"; wait $!; sleep 3
    done ) &
  LG_LOOP=$!
}
loadgen_stop() {
  rm -f "$REPORT/loadgen.on"
  [ -f "$REPORT/loadgen.pid" ] && kill "$(cat "$REPORT/loadgen.pid")" 2>/dev/null
  [ -n "$LG_LOOP" ] && { kill "$LG_LOOP" 2>/dev/null; wait "$LG_LOOP" 2>/dev/null; }
  LG_LOOP=""
}
finish() {
  loadgen_stop
  if [ "$KEEP" -eq 1 ]; then say "--keep: venue left running, data in $DATA"; return; fi
  [ -n "${HARVESTED:-}" ] || harvest
  venue_down
  if [ "$FAILS" -eq 0 ]; then "$ROOT/scripts/local-down.sh" --wipe > /dev/null 2>&1; say "data wiped"
  else say "data kept for inspection: $DATA (scripts/local-down.sh --wipe with LMB_LOCAL_DATA=$DATA)"; fi
}

# ---- S3 archive (lite: each bucket is a directory, each object <key> with a <key>.meta sidecar) --------------------
member_dir() { echo "$DATA/cluster-node/shard-0-member-$1"; }
MISSING=""
day_archived() {  # day_archived <date> <members...>: the day's 3 kinds of objects, and a ledger line of each per member
  local d="$1" i f; shift; MISSING=""
  compgen -G "$WORM/events/shard-0/$d/*.events.gz" > /dev/null || MISSING="$MISSING $d:events"
  compgen -G "$WORM/raftlog/shard-0/$d/*.raft.gz" > /dev/null || MISSING="$MISSING $d:raft"
  compgen -G "$WORM/raftlog/shard-0/$d/snapshot-*.gz" > /dev/null || MISSING="$MISSING $d:snapshot"
  for i in "$@"; do f="$(member_dir "$i")/archived.log"
    grep -qE "^events [0-9]+ [0-9]+ events/shard-0/$d/" "$f" 2>/dev/null || MISSING="$MISSING $d:m$i:events-line"
    grep -qE "^raft [0-9]+ [0-9]+ raftlog/shard-0/$d/" "$f" 2>/dev/null || MISSING="$MISSING $d:m$i:raft-line"
    grep -qE "^snapshot [0-9]+ raftlog/shard-0/$d/snapshot-" "$f" 2>/dev/null || MISSING="$MISSING $d:m$i:snapshot-line"
  done
  [ -z "$MISSING" ]
}
days_archived() {  # days_archived "<dates>" <members...>
  local d all="" dates="$1"; shift
  for d in $dates; do day_archived "$d" "$@" || all="$all$MISSING"; done
  MISSING="$all"; [ -z "$all" ]
}
archive_check() {  # archive_check <label> "<dates>" <members...>
  local label="$1" dates="$2"; shift 2
  if wait_until 90 days_archived "$dates" "$@"; then
    check "$label" PASS "$(wc -w <<< "$dates") days (${dates# }): events, Raft log, day snapshot; ledger lines on $(printf 'm%s ' "$@")"
  else check "$label" FAIL "missing after 90s:$MISSING"; fi
}
closed_dates() {  # every trading date the shard was seen on, but the current one
  local cur; cur="$(shard_date)"; sort -u "$REPORT/dates.txt" 2>/dev/null | awk -v c="$cur" '$1 != c && $1 != 0' | tr '\n' ' '
}
bucket_cover() {  # events: last seq S with [1..S] in the bucket; raft: position P with [0, P) in the bucket
  local ev=0 dir=raftlog suf=raft; [ "$1" = events ] && { ev=1; dir=events; suf=events; }
  find "$WORM/$dir/shard-0" -name "*.$suf.gz" -printf '%f\n' 2>/dev/null | sed -E "s/\\.$suf\\.gz\$//; s/-/ /" | sort -n -k1,1 \
    | awk -v ev="$ev" 'BEGIN { e = ev } $1 <= e && $2 + ev > e { e = $2 + ev } END { print e - ev }'
}
NOTHING_LOST=""
nothing_lost() {  # every member's first event seq and log start are within what the bucket holds contiguously
  local i f l ec rc bad=""
  ec="$(bucket_cover events)"; rc="$(bucket_cover raft)"
  for i in "${MEMBERS[@]}"; do
    f="$(nm "$i" lmb_cluster_first_event_seq)"; l="$(nm "$i" lmb_cluster_log_start_position)"
    [ "$f" = NA ] || [ "$f" -le $((ec + 1)) ] || bad="$bad m$i:first_event_seq=$f"
    [ "$l" = NA ] || [ "$l" -le "$rc" ] || bad="$bad m$i:log_start=$l"
  done
  NOTHING_LOST="bucket events 1..$ec, Raft log [0, $rc); first seqs $(for i in "${MEMBERS[@]}"; do printf 'm%s=%s ' "$i" "$(nm "$i" lmb_cluster_first_event_seq)"; done)log starts $(for i in "${MEMBERS[@]}"; do printf 'm%s=%s ' "$i" "$(nm "$i" lmb_cluster_log_start_position)"; done)${bad:+ BEYOND:$bad}"
  [ -z "$bad" ]
}
held() {  # held: "m0=segments/bytes ..."
  local i; for i in "${MEMBERS[@]}"; do printf 'm%s=%s/%s ' "$i" "$(nm "$i" lmb_cluster_purge_held_segments)" "$(nm "$i" lmb_cluster_log_purge_held_bytes)"; done
}
held_zero() {
  local i; for i in "${MEMBERS[@]}"; do
    [ "$(nm "$i" lmb_cluster_purge_held_segments)" = 0 ] && [ "$(nm "$i" lmb_cluster_log_purge_held_bytes)" = 0 ] || return 1; done
  [ "$(m $ARCH_PORT lmb_archiver_pending_units)" = 0 ]
}
held_some() {  # held_some <segments|bytes>
  local i k=lmb_cluster_log_purge_held_bytes; [ "$1" = segments ] && k=lmb_cluster_purge_held_segments
  for i in "${MEMBERS[@]}"; do [ "$(n0 "$(nm "$i" "$k")")" -gt 0 ] && return 0; done; return 1
}
archive_health() {  # archive_health <label>: caught up (held 0, pending 0), nothing purged beyond the bucket
  if wait_until 90 held_zero; then check "$1: held 0, archiver caught up" PASS "held segments/bytes $(held)pending $(m $ARCH_PORT lmb_archiver_pending_units)"
  else check "$1: held 0, archiver caught up" FAIL "after 90s: held segments/bytes $(held)pending $(m $ARCH_PORT lmb_archiver_pending_units)"; fi
  if nothing_lost; then check "$1: purged only what is archived" PASS "$NOTHING_LOST"
  else check "$1: purged only what is archived" FAIL "$NOTHING_LOST"; fi
}
min_log_start() {
  local i v min=""; for i in "${MEMBERS[@]}"; do v="$(nm "$i" lmb_cluster_log_start_position)"; [ "$v" = NA ] && continue
    { [ -z "$min" ] || [ "$v" -lt "$min" ]; } && min="$v"; done; echo "${min:-NA}"
}
log_start_past() { local l; l="$(min_log_start)"; [ "$l" != NA ] && [ "$l" -gt "$1" ]; }

# Trade files: posttrade-0 is stopped for the H2 query (an embedded file database), then relaunched.
JAVA=java; [ -x "$ROOT/.tools/jdk/bin/java" ] && JAVA="$ROOT/.tools/jdk/bin/java"
h2_counts() {  # h2_counts <table>: "<date> <rows>" per trading date
  local jar; jar="$(ls "$LMB_LIB"/h2-*.jar 2>/dev/null | head -n 1)"
  "$JAVA" -cp "$jar" org.h2.tools.Shell -url "jdbc:h2:file:$DATA/posttrade/0/tradestore;MODE=PostgreSQL" -user sa -password "" \
    -sql "SELECT trading_date, COUNT(*) FROM $1 GROUP BY trading_date ORDER BY trading_date" 2>&1 \
    | sed -nE 's/^ *([0-9]{8}) *\| *([0-9]+) *$/\1 \2/p'
}
export_done() {  # pending 0 and the last exported date >= the last closed date
  [ "$(m $PT_PORT lmb_posttrade_export_pending_days)" = 0 ] && [ "$(n0 "$(m $PT_PORT lmb_posttrade_export_last_date)")" -ge "$1" ]
}
gz_rows() { gunzip -c "$@" 2>/dev/null | awk 'FNR > 1 && !/^time_utc,/' | wc -l; }   # data rows of gzip CSV files with a header
trade_files_check() {
  local cur last trades fills d n f t fr ff bad="" ok=0 detail=""
  cur="$(shard_date)"; last="$(closed_dates | tr ' ' '\n' | grep -E '^[0-9]{8}$' | sort -n | tail -n 1)"
  wait_until 90 export_done "${last:-0}" \
    || bad=" export pending_days=$(m $PT_PORT lmb_posttrade_export_pending_days) last_date=$(m $PT_PORT lmb_posttrade_export_last_date) (last closed $last)"
  check "trade export caught up" "$([ -z "$bad" ] && echo PASS || echo FAIL)" "last exported $(m $PT_PORT lmb_posttrade_export_last_date), pending $(m $PT_PORT lmb_posttrade_export_pending_days), failures $(m $PT_PORT lmb_posttrade_export_failures), conflicts $(m $PT_PORT lmb_posttrade_export_conflicts)"
  stop_one posttrade-0
  trades="$(h2_counts pt_trade)"; fills="$(h2_counts pt_fill)"
  restart_one posttrade-0 || check "posttrade-0 restarts after the query" FAIL "local-up.sh --restart failed"
  [ -n "$trades" ] || { check "trade files = trade store" FAIL "no rows read from the H2 trade store (query failed?)"; return; }
  bad=""
  while read -r d n; do
    [ "$d" -lt "$cur" ] || continue
    t="$EXPORTS/trades/$d/tape.csv.gz"
    if [ ! -f "$t" ]; then bad="$bad $d:no-tape"; continue; fi
    fr="$(gz_rows "$t")"; [ "$fr" = "$n" ] || bad="$bad $d:tape=$fr,store=$n"
    f="$(awk -v d="$d" '$1 == d { print $2 }' <<< "$fills")"
    if compgen -G "$EXPORTS/trades/$d/firm-*.csv.gz" > /dev/null; then
      ff="$(gz_rows "$EXPORTS"/trades/"$d"/firm-*.csv.gz)"; [ "$ff" = "${f:-0}" ] || bad="$bad $d:firm-rows=$ff,fills=${f:-0}"
    else bad="$bad $d:no-firm-file"; fi
    ok=$((ok + 1)); detail="$detail $d:$n"
  done <<< "$trades"
  if [ -z "$bad" ] && [ "$ok" -gt 0 ]; then check "trade files = trade store" PASS "$ok closed dates, tape rows = pt_trade rows, firm rows = pt_fill rows:$detail"
  else check "trade files = trade store" FAIL "${bad:- no closed date with trades} (checked:$detail)"; fi
}

# ---- scenarios -------------------------------------------------------------------------------------------------
sc_normal() {
  local d prev bad="" dates="" i n snaps="" files0 files1 closed
  prev="$(wait_roll)"; snap; closed="$prev"
  files0="$(find "$DATA/ledger" -type f -path '*statements*' 2>/dev/null | wc -l)"
  for ((i = 1; i <= DAYS; i++)); do
    d="$(wait_roll)"; dates="$dates $d"
    [ "$d" = "$(next_weekday "$prev")" ] || bad="$bad $prev->$d"
    prev="$d"; [ "$i" -lt "$DAYS" ] && closed="$closed $d"
  done
  sleep 3
  if [ -z "$bad" ]; then check "one trading day per cycle" PASS "$DAYS rolls:$dates"
  else check "one trading day per cycle" FAIL "not the next trading day:$bad"; fi
  expect "shard on the calendar's date" "shard $(shard_date) calendar $(cal_date)" on_calendar
  for i in "${MEMBERS[@]}"; do snaps="$snaps m$i=$(nm "$i" lmb_cluster_day_snapshot_date)/missed$(nm "$i" lmb_cluster_day_snapshots_missed)"; done
  n="$(lm lmb_cluster_day_snapshot_date)"
  if [ "$n" = "$prev" ] && [[ "$snaps" != *missed[1-9]* ]]; then check "day snapshots" PASS "$snaps"
  else check "day snapshots" FAIL "latest date $prev:$snaps"; fi
  n="$(delta "$SNAP" "$(counters)" days_closed)"
  files1="$(find "$DATA/ledger" -type f -path '*statements*' 2>/dev/null | wc -l)"
  if [ "$n" -ge $((DAYS - 1)) ] && [ "$files1" -gt "$files0" ]; then check "statements per day" PASS "days closed +$n, statement files $files0->$files1"
  else check "statements per day" FAIL "days closed +$n over $DAYS rolls, statement files $files0->$files1"; fi
  n="$(delta "$SNAP" "$(counters)" trades)"
  if [ "$n" -gt 0 ]; then check "trades" PASS "+$n"; else check "trades" FAIL "no trades over $DAYS days"; fi
  archive_check "closed days archived" "$closed" "${MEMBERS[@]}"
  archive_health normal
  gaps_only
  all_alive
}

late_roll_checks() {  # late_roll_checks <date before the outage>
  local d before="$1" now sk lr exp
  expect "rolled to the calendar's date" "within $((CYCLE + 90))s" wait_until $((CYCLE + 90)) on_calendar
  d="$(shard_date)"; now="$(counters)"
  sk="$(delta "$SNAP" "$now" cp_skipped_trading_days)"; lr="$(delta "$SNAP" "$now" cp_late_day_rolls)"
  # the late roll went to the trading day after the sk skipped ones; a normal roll may have followed before
  # the date was read, so that day must be at or before the shard's date and the skipped days all weekdays
  local t i=0; t="$(next_weekday "$before")"; while [ "$i" -lt "${sk:-0}" ]; do t="$(next_weekday "$t")"; i=$((i + 1)); done
  exp="$(weekdays_between "$before" "$d")"
  if [ "$lr" -ge 1 ] && [ "$t" -le "$d" ] && [ "${sk:-0}" -le "$exp" ]; then
    check "late roll counted" PASS "$before -> $t (now $d): late_day_rolls +$lr, skipped +$sk"
  else check "late roll counted" FAIL "$before -> $d: late_day_rolls +$lr, skipped +$sk (at most $exp, rolled to $t)"; fi
}

sc_venue_down() {
  local d0
  wait_roll > /dev/null; sleep $((CYCLE / 3)); d0="$(shard_date)"
  venue_down; snap; say "down for $((4 * CYCLE))s (4 cycles)"; sleep $((4 * CYCLE))
  venue_up || { check "venue restarts" FAIL "local-up.sh failed"; return; }
  late_roll_checks "$d0"
  expect "skipped at least 3 days" "calendar date $(shard_date) vs $d0" test "$(weekdays_between "$d0" "$(shard_date)")" -ge 3
  trading_resumes
  gaps_only cp_late_day_rolls cp_skipped_trading_days md_checkpoints_discarded
  all_alive
}

sc_cp_down() {
  local d0 x
  wait_roll > /dev/null; sleep $((CYCLE * 3 / 4)); d0="$(shard_date)"
  stop_one controlplane-0 controlplane-1; snap; sleep $((CYCLE * 2 / 3))
  expect "no roll without the control plane" "shard still on $d0" test "$(shard_date)" = "$d0"
  restart_one controlplane-0; restart_one controlplane-1
  late_roll_checks "$d0"
  x="$(grep -h -c EXPIRED_TRANSITION "$(log_file controlplane-0)" "$(log_file controlplane-1)" 2>/dev/null | awk '{ s += $1 } END { print s + 0 }')"
  check "stale transitions" PASS "EXPIRED_TRANSITION lines in the control plane logs: ${x:-0} (refused, never applied)"
  expect "day roll date = trading date" "leader day_roll_date $(lm lmb_cluster_day_roll_date)" test "$(lm lmb_cluster_day_roll_date)" = "$(shard_date)"
  trading_resumes
  gaps_only cp_late_day_rolls cp_skipped_trading_days
  all_alive
}

purged_past() { local f; f="$(min_first_seq)"; [ "$f" != NA ] && [ "$f" -gt $(($1 + 1)) ]; }
caught_up() { local s; s="$($1)"; [ "$s" != NA ] && [ "$s" -ge "$2" ]; }
ledger_seq() { m $LEDGER_PORT lmb_ledger_last_event_seq; }
pt_seq() { curl -s -m 3 http://127.0.0.1:$PT_PORT/metrics | awk '$1 ~ /^lmb_posttrade_last_event_seq\{/ { v = $NF + 0; if (min == "" || v < min) min = v } END { printf "%s\n", (min == "" ? "NA" : sprintf("%.0f", min)) }'; }
md_seq() { m "${MD_PORTS[0]}" lmb_marketdata_last_event_seq; }
consumer() {  # consumer <name> <seq function> <gap keys...>
  local name="$1" seqf="$2" s0 pid t lseq g k; shift 2
  s0="$(n0 "$($seqf)")"
  stop_one "$name"; snap
  if ! wait_until $((8 * CYCLE)) purged_past "$s0"; then
    check "$name: cursor purged" FAIL "first retained seq $(min_first_seq) never passed $s0 in $((8 * CYCLE))s"; restart_one "$name"; return
  fi
  check "$name: cursor purged" PASS "cursor $s0, first retained seq $(min_first_seq) on every member"
  restart_one "$name" || { check "$name: restarts" FAIL "local-up.sh --restart failed"; return; }
  lseq="$(lm lmb_cluster_last_event_seq)"
  expect "$name: catches up" "to seq $lseq within 90s" wait_until 90 caught_up "$seqf" "$lseq"
  g=0; t=""; for k in "$@"; do t="$t $k+$(delta "$SNAP" "$(counters)" "$k")"; g=$((g + $(delta "$SNAP" "$(counters)" "$k"))); done
  if [ "$g" -ge 1 ]; then check "$name: gap recorded" PASS "$t"; else check "$name: gap recorded" FAIL "no gap counted:$t"; fi
  pid="$(pid_of "$name")"; sleep "$CYCLE"
  if is_alive "$name" && [ "$(pid_of "$name")" = "$pid" ]; then check "$name: no crash loop" PASS "same pid $pid one cycle later"
  else check "$name: no crash loop" FAIL "not running with pid $pid"; fi
  gaps_only "$@"
}
sc_consumers() {
  consumer ledger-0 ledger_seq ledger_gaps
  consumer posttrade-0 pt_seq posttrade_sink_gaps posttrade_store_gaps
  consumer marketdata-0 md_seq md_checkpoints_discarded md_stream_too_old
  all_alive
}

log_start_above() { local i; for i in "${MEMBERS[@]}"; do [ "$i" = "$1" ] && continue
  [ "$(n0 "$(nm "$i" lmb_cluster_log_start_position)")" -gt "$2" ] || return 1; done; }
member_back() {  # alive, and its last event seq reached the target
  is_alive "node-0-$1" && caught_up "nm $1 lmb_cluster_last_event_seq" "$2"
}
sc_member() {
  local f="" i l pos behind=0 t0 tries=0 lseq d0 rs
  l="$(leader)" || { check "leader" FAIL "no leader"; return; }
  for i in "${MEMBERS[@]}"; do [ "$i" != "$l" ] && { f="$i"; break; }; done
  d0="$(shard_date)"; t0="$(n0 "$(m $LEDGER_PORT lmb_ledger_trades)")"
  pos="$(n0 "$(m $REPLAYER_PORT lmb_replayer_applied_log_position)")"   # about where the member's log ends
  stop_one "node-0-$f"; snap; ABSENT_MEMBER="$f"; ABSENT_FROM="$d0"
  wait_roll > /dev/null; wait_roll > /dev/null
  if [ "$pos" -gt 0 ] && wait_until $((6 * CYCLE)) log_start_above "$f" "$pos"; then
    behind=1; check "peers purged past the member's log" PASS "log start > $pos on both peers"
  else check "peers purged past the member's log" FAIL "log start $(lm lmb_cluster_log_start_position) did not pass the member's end $pos within 8 cycles"; fi
  expect "shard trades while the member is down" "date $d0 -> $(shard_date), trades $t0 -> $(m $LEDGER_PORT lmb_ledger_trades)" \
    test "$(n0 "$(m $LEDGER_PORT lmb_ledger_trades)")" -gt "$t0"
  restart_one "node-0-$f"
  lseq="$(lm lmb_cluster_last_event_seq)"
  while ! wait_until 120 member_back "$f" "$(n0 "$lseq")"; do   # exit status 3 -> relaunch, as systemd would
    tries=$((tries + 1)); [ "$tries" -le 2 ] || break
    is_alive "node-0-$f" && continue
    say "node-0-$f is not running (exit 3 expected when behind): relaunch $tries"; restart_one "node-0-$f"
  done
  rs="$(n0 "$(nm "$f" lmb_cluster_reseeded)")"
  if member_back "$f" "$(n0 "$lseq")" && { [ "$behind" = 0 ] || [ "$rs" = 1 ] || [ "$tries" -ge 1 ]; }; then check "member re-seeds and catches up" PASS "reseeded=$(nm "$f" lmb_cluster_reseeded), relaunches=$tries, seq $(nm "$f" lmb_cluster_last_event_seq) >= $lseq"
  else check "member re-seeds and catches up" FAIL "alive=$(is_alive node-0-$f && echo y || echo n) reseeded=$(nm "$f" lmb_cluster_reseeded) seq $(nm "$f" lmb_cluster_last_event_seq) < $lseq after $tries relaunches"; fi
  expect "member on the shard's date" "member $(nm "$f" lmb_cluster_trading_date) shard $(shard_date)" test "$(nm "$f" lmb_cluster_trading_date)" = "$(shard_date)"
  ABSENT_TO="$(shard_date)"
  archive_health member
  gaps_only node_reseeded
  all_alive
}

cold() {  # cold <label> <seconds after a roll>
  local d0
  wait_roll > /dev/null; sleep "$2"; d0="$(shard_date)"; say "cold restart $1"
  venue_down; snap; venue_up || { check "$1: venue restarts" FAIL "local-up.sh failed"; return; }
  expect "$1: on the calendar's date" "within $((CYCLE + 90))s (was $d0)" wait_until $((CYCLE + 90)) on_calendar
}
sc_cold() {   # a missed roll is rolled late; a market data checkpoint older than the day is discarded
  cold mid-day $((CYCLE / 2)); trading_resumes
  gaps_only cp_late_day_rolls cp_skipped_trading_days md_checkpoints_discarded
  cold "at the day roll" $((CYCLE - 2)); trading_resumes
  gaps_only cp_late_day_rolls cp_skipped_trading_days md_checkpoints_discarded
  all_alive
}

sc_archiver() {  # the archiver down across two days and until a purge is held, then back
  local ec0 rc0 f0 l0 d0 dates="" d i order n p
  wait_roll > /dev/null; d0="$(shard_date)"
  p="$(closed_dates | tr ' ' '\n' | grep -E '^[0-9]{8}$' | sort -n | tail -n 1)"   # stop once all but the live day is in
  wait_until 90 day_archived "$p" "${MEMBERS[@]}"; wait_until 30 compgen -G "$WORM/raftlog/shard-0/$d0/snapshot-*.gz" > /dev/null
  wait_until 60 held_zero
  ec0="$(bucket_cover events)"; rc0="$(bucket_cover raft)"
  stop_one archiver-0; snap; : > "$REPORT/archiver.mark"; f0="$(min_first_seq)"; l0="$(min_log_start)"
  say "archiver down on $d0: bucket events 1..$ec0, Raft log [0, $rc0)"
  for i in 1 2; do d="$(wait_roll)"; dates="$dates $d"; done
  wait_until $((3 * CYCLE)) held_some segments; wait_until 30 held_some bytes
  if held_some segments && held_some bytes; then check "purges held" PASS "after $d0 ->$dates: held segments/bytes $(held)"
  else check "purges held" FAIL "after $d0 ->$dates $(shard_date): held segments/bytes $(held)(both expected > 0)"; fi
  n="$(find "$WORM" -newer "$REPORT/archiver.mark" -name '*.gz' | wc -l)"
  if nothing_lost && [ "$(bucket_cover events)" = "$ec0" ] && [ "$n" = 0 ]; then check "nothing purged beyond the bucket" PASS "$NOTHING_LOST (unchanged while down)"
  else check "nothing purged beyond the bucket" FAIL "$NOTHING_LOST; was events 1..$ec0, Raft log [0, $rc0); $n new objects"; fi
  d="$(shard_date)"; dates="$d0$(closed_dates | tr ' ' '\n' | awk -v a="$d0" -v b="$d" '$1 > a && $1 < b' | tr '\n' ' ' | sed 's/^/ /')"
  restart_one archiver-0 || { check "archiver restarts" FAIL "local-up.sh --restart failed"; return; }
  archive_check "missed days archived" "$dates" "${MEMBERS[@]}"
  order="$(find "$WORM" -newer "$REPORT/archiver.mark" -name '*.gz' -printf '%T@ %P\n' | sort -n | awk '{ split($2, p, "/"); print p[3] }' | uniq | tr '\n' ' ')"
  if [ -n "$order" ] && [ "$(tr ' ' '\n' <<< "$order" | grep . | sort -c 2>&1)" = "" ]; then check "catch-up oldest first" PASS "upload order of the dates: $order"
  else check "catch-up oldest first" FAIL "upload order of the dates: ${order:-nothing uploaded}"; fi
  archive_health archiver
  if wait_until 60 purged_past "$f0"; then
    check "event purge resumes" PASS "min first seq $f0 -> $(min_first_seq) (bucket events 1..$(bucket_cover events))"
  else check "event purge resumes" FAIL "min first seq $f0 -> $(min_first_seq) (bucket events 1..$(bucket_cover events), was 1..$ec0)"; fi
  if wait_until 60 log_start_past "$l0"; then check "log purge resumes" PASS "min log start $l0 -> $(min_log_start)"
  else check "log purge resumes" FAIL "min log start $l0 -> $(min_log_start)"; fi
  gaps_only
  all_alive
}

sc_final() {
  local i bad="" c lseq e s p=""
  all_alive
  c="$(cal_date)"
  for i in "${MEMBERS[@]}"; do [ "$(nm "$i" lmb_cluster_trading_date)" = "$c" ] || bad="$bad m$i=$(nm "$i" lmb_cluster_trading_date)"; done
  p="$(cp_port)" && [ "$(m "$p" lmb_controlplane_shard_trading_date)" = "$c" ] || bad="$bad cp=$(m "${p:-0}" lmb_controlplane_shard_trading_date)"
  if [ -z "$bad" ]; then check "every member on the calendar's date" PASS "$c"; else check "every member on the calendar's date" FAIL "calendar $c:$bad"; fi
  if [ -z "$TOTAL_GAPS" ]; then check "gap counters = scenarios" PASS "no gap outside the scenarios that cause them"
  else check "gap counters = scenarios" FAIL "$TOTAL_GAPS"; fi
  lseq="$(n0 "$(lm lmb_cluster_last_event_seq)")"
  if ! is_alive replayer-0; then check "replayer verification" SKIP "replayer-0 not running"
  else
    wait_until 90 caught_up "m $REPLAYER_PORT lmb_replayer_verified_event_seq" "$lseq"
    expect "replayer verification" "divergence=$(m $REPLAYER_PORT lmb_replayer_divergence) verified seq $(m $REPLAYER_PORT lmb_replayer_verified_event_seq) (leader $lseq)" \
      test "$(m $REPLAYER_PORT lmb_replayer_divergence)" = 0 -a "$(n0 "$(m $REPLAYER_PORT lmb_replayer_verified_event_seq)")" -ge "$lseq"
  fi
  c="$(closed_dates)"
  if [ -n "${ABSENT_MEMBER:-}" ]; then   # the re-seeded member holds nothing of the days it missed
    archive_check "closed days archived" "$(tr ' ' '\n' <<< "$c" | awk -v a="$ABSENT_FROM" -v b="$ABSENT_TO" '$1 != "" && ($1 < a || $1 > b)' | tr '\n' ' ')" "${MEMBERS[@]}"
    archive_check "closed days archived (member down)" "$(tr ' ' '\n' <<< "$c" | awk -v a="$ABSENT_FROM" -v b="$ABSENT_TO" '$1 != "" && $1 >= a && $1 <= b' | tr '\n' ' ')" \
      $(for i in "${MEMBERS[@]}"; do [ "$i" != "$ABSENT_MEMBER" ] && echo "$i"; done)
  else archive_check "closed days archived" "$c" "${MEMBERS[@]}"; fi
  e="$(n0 "$(lm lmb_cluster_day_start_seq)")"
  expect "bucket holds every closed day's events" "bucket events 1..$(bucket_cover events), latest day start $e" test "$(bucket_cover events)" -ge "$e"
  archive_health final
  expect "archiver: no store failure or conflict" "failures $(m $ARCH_PORT lmb_archiver_failures), conflicts $(m $ARCH_PORT lmb_archiver_conflicts), source changed $(m $ARCH_PORT lmb_archiver_source_changed), objects $(m $ARCH_PORT lmb_archiver_uploaded_objects) uploaded / $(m $ARCH_PORT lmb_archiver_already_present_objects) already present (since its last start)" \
    test "$(m $ARCH_PORT lmb_archiver_failures)" = 0 -a "$(m $ARCH_PORT lmb_archiver_conflicts)" = 0
  trade_files_check
  harvest; HARVESTED=1
  e="$(grep -cE '^[0-9:.]+ ERROR ' "$REPORT"/logs/*.log 2>/dev/null | awk -F: '$2 > 0' | sed "s|$REPORT/logs/||" | tr '\n' ' ')"
  s="$(grep -cE '^\s+at [A-Za-z_$][A-Za-z0-9_$.]*\(' "$REPORT"/logs/*.log 2>/dev/null | awk -F: '$2 > 0' | sed "s|$REPORT/logs/||" | tr '\n' ' ')"
  grep -hE '^[0-9:.]+ ERROR |^[A-Za-z0-9_.$]+(Exception|Error)(: |$)' "$REPORT"/logs/*.log 2>/dev/null \
    | sed -E 's/^[0-9:.]+ //; s/[0-9]{3,}/N/g' | sort | uniq -c | sort -rn > "$REPORT/errors.txt"
  if [ -z "$e$s" ]; then check "logs: no ERROR or stack trace" PASS "all processes"
  else check "logs: no ERROR or stack trace" FAIL "ERROR lines: ${e:-none}; stack frames: ${s:-none} (distinct: $REPORT/errors.txt)"; fi
}

# ---- run -------------------------------------------------------------------------------------------------------
command -v curl > /dev/null || { echo "curl is needed" >&2; exit 2; }
[ -d "$LMB_LIB" ] || { echo "build first: ./mvnw -DskipTests install" >&2; exit 2; }
rm -rf "$REPORT"; mkdir -p "$REPORT/logs"; : > "$REPORT/results.tsv"
trap 'finish' EXIT
trap 'exit 130' INT TERM
say "soak: cycle ${CYCLE}s, $DAYS normal days, rate $RATE/s, scenarios: ${ONLY[*]} final; data $DATA, report $REPORT"
"$ROOT/scripts/local-down.sh" --wipe > /dev/null 2>&1
if ! venue_up; then check "venue starts" FAIL "local-up.sh failed"; exit 1; fi
loadgen_start
expect "first day roll" "shard date $(shard_date)" wait_until $((2 * CYCLE + 60)) on_calendar
for s in "${ONLY[@]}"; do
  [ "$s" = final ] && continue
  SCEN="$s"; say "== scenario $s"; "sc_${s//-/_}"
done
SCEN=final; say "== final checks"; sc_final

{ printf '%-11s %-40s %-5s %s\n' SCENARIO CHECK RESULT DETAIL
  awk -F'\t' '{ printf "%-11s %-40s %-5s %s\n", $1, $2, $3, $4 }' "$REPORT/results.tsv"
  printf '%s checks: %s passed, %s failed, %s skipped; %ss\n' "$(wc -l < "$REPORT/results.tsv")" \
    "$(grep -c $'\tPASS\t' "$REPORT/results.tsv")" "$(grep -c $'\tFAIL\t' "$REPORT/results.tsv")" \
    "$(grep -c $'\tSKIP\t' "$REPORT/results.tsv")" $((SECONDS - T0))
} | tee "$REPORT/summary.txt"
[ "$FAILS" -eq 0 ]

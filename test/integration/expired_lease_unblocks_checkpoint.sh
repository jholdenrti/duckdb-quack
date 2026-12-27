#!/usr/bin/env bash
#
# A client SIGKILLed while holding an open DDL transaction leaves its server-side connection
# behind. Its heartbeats stop, so the lease lapses, but before the expired-lease sweep the
# server only noticed that when a later message arrived on that same connection id, which a
# dead client never sends. The orphaned transaction then held DuckDB's shared checkpoint lock
# forever and CHECKPOINT failed with "there are other write transactions active".
#
# This test asserts:
#   [1] baseline CHECKPOINT succeeds
#   [2] an INSERT-only orphan never blocks CHECKPOINT (control: a row append takes only the
#       vacuum lock, so the DDL result below cannot silently become vacuous)
#   [3] a DDL orphan blocks CHECKPOINT; after the lease lapses plus a sweep, with traffic from
#       other clients only, CHECKPOINT succeeds, the orphan is gone from
#       quack_active_connections() and its table was rolled back
#   [4] a LIVE heartbeating client holding a DDL transaction is NOT reaped: it still blocks
#       CHECKPOINT long after the lease timeout, and its COMMIT then succeeds
#
# Usage:   test/integration/expired_lease_unblocks_checkpoint.sh
#          (QUACK_DUCKDB / QUACK_EXTENSION / QUACK_TEST_PORT override the defaults)
# Exit:    0 = all checks passed, non-zero = at least one check failed.
set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DB="${QUACK_DUCKDB:-$REPO_ROOT/build/release/duckdb}"
EXT="${QUACK_EXTENSION:-$REPO_ROOT/build/release/extension/quack/quack.duckdb_extension}"
PORT="${QUACK_TEST_PORT:-9931}"
URI="quack:localhost:$PORT"
HB=3   # client heartbeat_timeout (s); clients heartbeat every ~HB/3 s

W="$(mktemp -d "${TMPDIR:-/tmp}/quack_lease.XXXXXX")"
SRV_FIFO="$W/srv.fifo"; ORPH_FIFO="$W/orph.fifo"; LIVE_FIFO="$W/live.fifo"

SRVPID=""; ORPHPID=""; LIVEPID=""; FAILED=0
fail() { echo "FAIL: $*" >&2; exit 1; }
check() { if eval "$1"; then echo "      ok:   $2"; else echo "      FAIL: $2" >&2; FAILED=1; fi; }
cleanup() {
  for p in "$ORPHPID" "$LIVEPID" "$SRVPID"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null; done
  rm -rf "$W"
}
trap cleanup EXIT
[ -x "$DB" ]  || fail "duckdb shell not found at $DB (build it, or set QUACK_DUCKDB)"
[ -f "$EXT" ] || fail "quack extension not found at $EXT (build it, or set QUACK_EXTENSION)"
mkfifo "$SRV_FIFO" "$ORPH_FIFO" "$LIVE_FIFO"
PRE="LOAD '$EXT';"

# rpc SQL: run SQL on the server from a fresh, short-lived client (its own server connection).
rpc() { timeout 20 "$DB" -unsigned -no-agent -batch -noheader -list -c "$PRE FROM quack_query('$URI', '$1', token='asdf');" 2>&1; }
ckpt() {
  local out; out="$(rpc 'CHECKPOINT')"
  if echo "$out" | grep -qi "other write transactions active"; then echo "BLOCKED"
  elif echo "$out" | grep -qi "error\|exception"; then echo "ERROR:$(echo "$out" | tr '\n' ' ')"
  else echo "SUCCEEDED"; fi
}
# nconns PATTERN: number of server connections whose last query matches PATTERN
nconns() {
  rpc "SELECT count(*) FROM quack_active_connections() WHERE query LIKE ''%$1%'' AND query NOT LIKE ''%quack_active_connections%''" | tail -1
}
ntables() { rpc "SELECT count(*) FROM duckdb_tables WHERE table_name = ''$1''" | tail -1; }
# traffic SECONDS: messages from other, short-lived clients only, never on the orphan's id
traffic() { local end=$(( $(date +%s) + $1 )); while [ "$(date +%s)" -lt "$end" ]; do rpc "SELECT 1" >/dev/null; sleep 0.5; done; }

# --- server: separate process, on-disk catalog ---
setsid "$DB" -unsigned -no-agent "$W/cat.db" < "$SRV_FIFO" > "$W/srv.log" 2>&1 & SRVPID=$!
exec 3>"$SRV_FIFO"
echo "$PRE" >&3
echo "CALL quack_serve('$URI', token='asdf');" >&3
echo "CREATE TABLE t(i INTEGER); INSERT INTO t VALUES (10);" >&3
for _ in $(seq 1 60); do rpc "SELECT 42" | grep -qx 42 && break; sleep 0.25; done
rpc "SELECT 42" | grep -qx 42 || fail "server never became reachable; log: $(cat "$W/srv.log")"

# start_orphan SQL: a client ATTACHes with heartbeat_timeout HB, BEGINs, runs SQL, never commits.
start_orphan() {
  setsid "$DB" -unsigned -no-agent < "$ORPH_FIFO" > "$W/orph.log" 2>&1 & ORPHPID=$!
  exec 4>"$ORPH_FIFO"
  echo "$PRE" >&4
  echo "ATTACH '$URI' AS r (token 'asdf', heartbeat_timeout $HB);" >&4
  echo "BEGIN;" >&4
  echo "$1" >&4
  sleep 2
}
kill_orphan() { kill -9 "$ORPHPID"; wait "$ORPHPID" 2>/dev/null; ORPHPID=""; exec 4>&-; }

echo "[1] baseline"
r="$(ckpt)"; check '[ "$r" = SUCCEEDED ]' "baseline CHECKPOINT: $r"

echo "[2] control: an INSERT-only orphan never blocks CHECKPOINT"
start_orphan "INSERT INTO r.t VALUES (1);"
r="$(ckpt)"; check '[ "$r" = SUCCEEDED ]' "insert orphan alive, CHECKPOINT: $r"
kill_orphan
traffic $((HB + 2))
r="$(ckpt)"; check '[ "$r" = SUCCEEDED ]' "insert orphan killed +$((HB + 2))s, CHECKPOINT: $r"

echo "[3] a DDL orphan blocks CHECKPOINT until its expired lease is swept"
start_orphan "CREATE TABLE r.migration_v2(id INTEGER);"
n="$(nconns migration_v2)"; check '[ "$n" = 1 ]' "ddl orphan holds a server connection (count=$n)"
r="$(ckpt)"; check '[ "$r" = BLOCKED ]' "ddl orphan alive, CHECKPOINT: $r"
kill_orphan
r="$(ckpt)"; check '[ "$r" = BLOCKED ]' "ddl orphan just killed (lease not yet lapsed), CHECKPOINT: $r"
# lease lapses HB s after the last heartbeat (<= ~1.2 s before the kill); one sweep interval is 1 s
traffic $((HB + 2))
r="$(ckpt)"; check '[ "$r" = SUCCEEDED ]' "ddl orphan killed +$((HB + 2))s with other traffic, CHECKPOINT: $r"
n="$(nconns migration_v2)"; check '[ "$n" = 0 ]' "orphan gone from quack_active_connections() (count=$n)"
n="$(ntables migration_v2)"; check '[ "$n" = 0 ]' "orphan's migration_v2 rolled back (count=$n)"

echo "[4] a live heartbeating client holding a DDL transaction is not reaped"
setsid "$DB" -unsigned -no-agent < "$LIVE_FIFO" > "$W/live.log" 2>&1 & LIVEPID=$!
exec 5>"$LIVE_FIFO"
echo "$PRE" >&5
echo "ATTACH '$URI' AS l (token 'asdf', heartbeat_timeout $HB);" >&5
echo "BEGIN;" >&5
echo "CREATE TABLE l.live_tx(id INTEGER);" >&5
sleep 2
traffic $((3 * HB))
n="$(nconns live_tx)"; check '[ "$n" = 1 ]' "live client still connected after $((3 * HB))s (count=$n)"
r="$(ckpt)"; check '[ "$r" = BLOCKED ]' "live client's transaction still open, CHECKPOINT: $r"
echo "COMMIT;" >&5
echo "SELECT 'live-committed';" >&5
exec 5>&-; wait "$LIVEPID" 2>/dev/null; LIVEPID=""
check 'grep -q live-committed "$W/live.log" && ! grep -qi "error" "$W/live.log"' "live client COMMIT succeeded ($(tr '\n' ' ' < "$W/live.log" | cut -c1-200))"
n="$(ntables live_tx)"; check '[ "$n" = 1 ]' "live_tx persisted (count=$n)"
r="$(ckpt)"; check '[ "$r" = SUCCEEDED ]' "after live COMMIT, CHECKPOINT: $r"

if [ "$FAILED" -ne 0 ]; then echo "FAIL: see checks above" >&2; exit 1; fi
echo "PASS: expired leases are swept without a message on the dead id; live leases are kept"

#!/usr/bin/env bash
# Benchmark runner: wraps a k6 scenario with cache-state setup and DB QPS capture.
#
# Usage: ./run.sh <scenario> <cold|hot> <label>
#   scenario: s1_latest_cold | s2_latest_hot | s3_following | s4_popularity |
#             s5_visibility | s7_pagination
#   label:    baseline | m1a | ... (used in the raw JSON filename)
#
# Examples:
#   ./run.sh s1_latest_cold cold baseline
#   ./run.sh s2_latest_hot hot m1a
#   ./run.sh s3_following hot m1a
#   ./run.sh s5_visibility cold m1a
set -uo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6="${K6:-$HOME/.local/bin/k6}"
SCENARIO="${1:?usage: run.sh <scenario> <cold|hot> <label>}"
MODE="${2:-hot}"
LABEL="${3:-local}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
TOKENS="$BENCH_DIR/tokens.txt"
SCRIPT="$BENCH_DIR/k6/${SCENARIO}.js"
RAW_DIR="$BENCH_DIR/raw"
MYSQL_CONTAINER="${MYSQL_CONTAINER:-feed-quality-mysql-1}"
REDIS_CONTAINER="${REDIS_CONTAINER:-feed-quality-redis-1}"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-123456}"

if [[ ! -f "$SCRIPT" ]]; then
  echo "no such script: $SCRIPT" >&2
  exit 2
fi
if [[ ! -f "$TOKENS" ]]; then
  echo "missing $TOKENS; run: JWT_SECRET=... go run ./bench/seed -reset" >&2
  exit 2
fi
mkdir -p "$RAW_DIR"
TS="$(date +%Y%m%d-%H%M%S)"
RAW="$RAW_DIR/${LABEL}-${SCENARIO}-${MODE}-${TS}.json"

mysql_questions() {
  sg docker -c "docker exec $MYSQL_CONTAINER mysql -uroot -p$MYSQL_ROOT_PASSWORD -N -e \"SHOW GLOBAL STATUS LIKE 'Questions'\"" 2>/dev/null | awk '{print $2}'
}

redis_flush() {
  sg docker -c "docker exec $REDIS_CONTAINER redis-cli -a 123456 FLUSHALL" >/dev/null 2>&1
}

if [[ "$MODE" == "cold" ]]; then
  redis_flush
  echo "cache: FLUSHALL"
fi

# Warm for 10s using a dedicated script; only for the steady-state scenarios.
if [[ "$MODE" == "hot" && ( "$SCENARIO" == s1_* || "$SCENARIO" == s2_* || "$SCENARIO" == s3_* || "$SCENARIO" == s4_* ) ]]; then
  case "$SCENARIO" in
    s3_*) WARM_ENDPOINT="following" ;;
    s4_*) WARM_ENDPOINT="popularity" ;;
    *) WARM_ENDPOINT="latest" ;;
  esac
  echo "cache: warming 10s ($WARM_ENDPOINT)"
  "$K6" run -q -e TOKENS="$TOKENS" -e BASE_URL="$BASE_URL" -e WARM_ENDPOINT="$WARM_ENDPOINT" \
    --summary-export "/tmp/k6-warm-$$.json" "$BENCH_DIR/k6/warm.js" >/dev/null 2>&1 || true
fi

q0="$(mysql_questions)"
t0="$(date +%s.%N)"
"$K6" run -e TOKENS="$TOKENS" -e BASE_URL="$BASE_URL" -e RUN_ID="$(date +%s)" \
  -e MAX_POLL_SECONDS="${MAX_POLL_SECONDS:-90}" \
  --summary-export "$RAW" "$SCRIPT"
rc=$?
t1="$(date +%s.%N)"
q1="$(mysql_questions)"

awk -v q0="${q0:-0}" -v q1="${q1:-0}" -v t0="$t0" -v t1="$t1" -v raw="$RAW" 'BEGIN {
  dt = t1 - t0; if (dt <= 0) dt = 1;
  printf "DB QPS: %.2f (Questions %d -> %d over %.1fs)\n", (q1-q0)/dt, q0, q1, dt;
  printf "raw: %s\n", raw;
}'
exit "$rc"

#!/usr/bin/env bash
# QUICKSTART.md, run end to end and checked: a stand-in chain, the engine
# with the bdns module on a file-backed store, a zone's topics asked for on
# demand, the zone created, changed, read back and proven, and the engine's
# own view of it (topic managers, a lookup, metrics). `make quickstart-check`
# runs it, and so does CI. Everything it starts listens on loopback and is
# stopped at exit.
#
#   ENGINE      the overlay-engine binary (default ./overlay-engine)
#   TOOLS       where bdns and devchain are, or are installed to when
#               missing (default: $QS_DIR/bin)
#   BDNS_VERSION  the bdns release the tools come from (default v0.17.0)
#   QS_DIR      the working directory (default: a new temporary one, removed
#               at exit; a directory you name is kept)
#   CHAIN_PORT, ENGINE_PORT   default 8480, 8280
set -euo pipefail

ENGINE=${ENGINE:-$PWD/overlay-engine}
BDNS_VERSION=${BDNS_VERSION:-v0.17.0}
CHAIN_PORT=${CHAIN_PORT:-8480}
ENGINE_PORT=${ENGINE_PORT:-8280}
keep=1
if [ -z "${QS_DIR:-}" ]; then
  QS_DIR=$(mktemp -d)
  keep=0
fi
mkdir -p "$QS_DIR"
cd "$QS_DIR"
TOOLS=${TOOLS:-$QS_DIR/bin}
CHAIN=http://127.0.0.1:$CHAIN_PORT
HOST=http://127.0.0.1:$ENGINE_PORT
export BDNS_HOME=$QS_DIR/owner

pids=()
cleanup() {
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [ "$keep" = 0 ]; then rm -r "$QS_DIR"; fi
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "quickstart: $*" >&2; exit 1; }
# free PORT: fail when something already listens there, so a check below
# never reads another program's answer.
free() {
  if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then
    fail "port $1 is in use: set CHAIN_PORT or ENGINE_PORT"
  fi
}
# up NAME PID URL: wait until URL answers, or fail when the process is gone.
up() {
  for _ in $(seq 1 100); do
    curl -sf -o /dev/null "$3" && return 0
    kill -0 "$2" 2>/dev/null || fail "$1 stopped: see $QS_DIR/$1.log"
    sleep 0.1
  done
  fail "$1 did not answer at $3"
}

[ -x "$ENGINE" ] || fail "no engine at $ENGINE: run make build"
free "$CHAIN_PORT"
free "$ENGINE_PORT"

say "0. the tools: bdns and devchain $BDNS_VERSION"
if [ ! -x "$TOOLS/bdns" ] || [ ! -x "$TOOLS/devchain" ]; then
  mkdir -p "$TOOLS"
  GOBIN=$TOOLS GOWORK=off GOFLAGS= go install \
    "github.com/lightwebinc/bdns/cmd/bdns@$BDNS_VERSION" \
    "github.com/lightwebinc/bdns/cmd/devchain@$BDNS_VERSION"
fi

say "1. the stand-in chain and the engine"
"$TOOLS/devchain" -listen "127.0.0.1:$CHAIN_PORT" >devchain.log 2>&1 &
pids+=($!)
up devchain $! "$CHAIN/v1/tip"
cat >engine.env <<ENV
OVERLAY_LISTEN=127.0.0.1
OVERLAY_PORT=$ENGINE_PORT
OVERLAY_MODULES=anytx,bdns
OVERLAY_TOPICS=tm_demo
OVERLAY_ANYTX_TOPICS=tm_demo
OVERLAY_STORE_INDEX=pebble://$QS_DIR/store/index
OVERLAY_STORE_BLOBS=file://$QS_DIR/store/blobs
OVERLAY_CHAIN_TRACKER_URL=$CHAIN
OVERLAY_CHAIN_NETWORK=all
OVERLAY_GENESIS_HASH=0000000000000000000000000000000000000000000000000000000000000000
OVERLAY_TOPICS_DYNAMIC_FILE=$QS_DIR/store/topics.json
OVERLAY_TOPICS_DYNAMIC_KEYS=OVERLAY_TOPICS,BDNS_ZONES
BDNS_NETWORK=regtest
ENV
mkdir -p store
env $(cat engine.env) "$ENGINE" >engine.log 2>&1 &
engine=$!
pids+=("$engine")
up engine "$engine" "$HOST/readyz"
curl -sf "$HOST/listTopicManagers" | tee topics0.json
echo
grep -q '"tm_demo"' topics0.json || fail "the engine does not carry tm_demo"

say "2. a home, and coin that is not money"
"$TOOLS/bdns" init -network regtest -chain "asset:$CHAIN" -settle "rpc:$CHAIN/rpc" -headers "$CHAIN" -hosts "$HOST"
"$TOOLS/bdns" fund -blocks 101
"$TOOLS/bdns" pool | tee pool.txt
grep -q 'record set chain outputs   1 ready' pool.txt || fail "the pool is not ready"

say "3. a zone: the engine does not carry its topics yet, and says so"
"$TOOLS/bdns" create -domain example.com 2>&1 | tee create.txt || true
grep -q 'this host does not carry' create.txt || fail "the engine took a topic it was never asked to carry"
zones=$(sed -n 's/^hosts      BDNS_ZONES=//p' create.txt)
topics=$(sed -n 's/^topic      //p' create.txt | paste -sd, -)
[ -n "$zones" ] && [ -n "$topics" ] || fail "create printed no zones or topics"

say "4. ask the engine for the zone's topics (topics on demand)"
quote() { printf '"%s"' "${1//,/\",\"}"; }
curl -sf -X POST "$HOST/admin/topics" -H 'content-type: application/json' -d @- <<JSON | tee ask.json
{"id": "example.com", "ttl_seconds": 3600,
 "settings": {"OVERLAY_TOPICS": [$(quote "$topics")], "BDNS_ZONES": [$(quote "$zones")]}}
JSON
echo
curl -sf "$HOST/listTopicManagers" >topics1.json
for t in ${topics//,/ }; do
  grep -q "\"$t\"" topics1.json || fail "the engine does not carry $t after the ask"
done
"$TOOLS/bdns" confirm

say "5. records in the zone, read back and verified"
"$TOOLS/bdns" set @ 3600 NS ns1.example.net.
"$TOOLS/bdns" set www 300 A 192.0.2.1
"$TOOLS/bdns" show | tee show.txt
grep -q '^www 300 A 192.0.2.1$' show.txt || fail "show does not list www"

say "6. proofs: present, and absent"
"$TOOLS/bdns" prove www A | tee prove.txt
grep -q '^present  www A' prove.txt || fail "no proof of presence"
"$TOOLS/bdns" prove nothing-here | tee absent.txt
grep -q '^absent ' absent.txt || fail "no proof of absence"

say "7. the engine's own view: admissions, by topic"
curl -sf "$HOST/metrics" | grep '^overlay_go_admissions_total' | tee admissions.txt
for t in ${topics//,/ }; do
  grep -q "topic=\"$t\"} [1-9]" admissions.txt || fail "no admission counted on $t"
done

say "8. a restart keeps the store, the ask and the zone"
kill "$engine"
wait "$engine" 2>/dev/null || true
env $(cat engine.env) "$ENGINE" >>engine.log 2>&1 &
engine=$!
pids+=("$engine")
up engine "$engine" "$HOST/readyz"
"$TOOLS/bdns" show | tee show2.txt
grep -q '^www 300 A 192.0.2.1$' show2.txt || fail "the zone did not survive a restart"

say "done"

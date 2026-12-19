#!/usr/bin/env bash
# The container image, started and checked: borg's stand-in chain as the
# header source, the image with every compiled-in module mounted (borg
# version 2 among them) on a named volume, /readyz answering 200 and every
# module's topics served. `make image-check` runs it, and so does CI. The
# chain listens on loopback; the container shares the host's network.
#
#   IMAGE          the image to check (default overlay-engine:local)
#   TOOLS          where devchain is, or is installed to when missing
#                  (default: a temporary directory)
#   CHAIN_PORT, ENGINE_PORT   default 8480, 8280
set -euo pipefail

IMAGE=${IMAGE:-overlay-engine:local}
CHAIN_PORT=${CHAIN_PORT:-8480}
ENGINE_PORT=${ENGINE_PORT:-8280}
work=$(mktemp -d)
TOOLS=${TOOLS:-$work/bin}
name=overlay-engine-check-$$
volume=$name
chain=

cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
  if [ -n "$chain" ]; then kill "$chain" 2>/dev/null || true; fi
  wait 2>/dev/null || true
  rm -r "$work" || true
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() {
  echo "image-check: $*" >&2
  docker logs "$name" 2>&1 | tail -40 >&2 || true
  exit 1
}

# The devchain of the borg release go.mod pins: the chain moves with the pin.
borg=$(GOWORK=off go list -m -f '{{.Version}}' github.com/lightwebinc/borg)
say "the stand-in chain: borg devchain $borg"
if [ ! -x "$TOOLS/devchain" ]; then
  mkdir -p "$TOOLS"
  GOBIN=$TOOLS GOWORK=off GOFLAGS='' go install "github.com/lightwebinc/borg/cmd/devchain@$borg"
fi
"$TOOLS/devchain" -listen "127.0.0.1:$CHAIN_PORT" >"$work/devchain.log" 2>&1 &
chain=$!
for _ in $(seq 1 100); do
  curl -sf -o /dev/null "http://127.0.0.1:$CHAIN_PORT/v1/tip" && break
  kill -0 "$chain" 2>/dev/null || { cat "$work/devchain.log" >&2; fail "devchain stopped"; }
  sleep 0.1
done
curl -sf -o /dev/null "http://127.0.0.1:$CHAIN_PORT/v1/tip" || { cat "$work/devchain.log" >&2; fail "devchain did not answer in 10 s"; }

v=$(docker run --rm "$IMAGE" version)
say "the image: $v"
case $v in *"${WANT_VERSION:-check}"*) ;; *) fail "the image reports version '$v', not ${WANT_VERSION:-check}" ;; esac
[ "$(docker run --rm --entrypoint id "$IMAGE" -u)" = 65532 ] || fail "the image does not run as uid 65532"

# Every module the binary carries, with the least each needs to mount
# (cmd/overlay-engine/mountall_test.go), its state under the volume.
zone=ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100
site=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
# The topics bdns and bweb derive from that zone and that site.
zone_topic=tm_bdns_cdgulorskubgvaerfoucixxmgovw
site_topic=tm_bweb_00112233445566778899aabbccddeeff00112233445566778899aabb
state=/var/lib/overlay-engine
say "the host: every module mounted"
docker volume create "$volume" >/dev/null
docker run -d --name "$name" --network host -v "$volume:$state" \
  -e OVERLAY_LISTEN=127.0.0.1 \
  -e OVERLAY_PORT="$ENGINE_PORT" \
  -e OVERLAY_MODULES=anytx,bbox,bdns,blogs,borg,bsecret,bstore,bweb,finger \
  -e OVERLAY_TOPICS=tm_demo,tm_bbox_support_qzxkvbmwtr,tm_log_example_app_qzxkvbmwtr,tm_borg_example_qzxkvbmwtr,tm_bsecret_example_hmqzvtkwrx,tm_bstore_photos_hmqzvtkwrx,tm_finger,$zone_topic,$site_topic \
  -e OVERLAY_ANYTX_TOPICS=tm_demo \
  -e BBOX_OFFICES=support_qzxkvbmwtr -e BBOX_STATE_DIR=$state/bbox \
  -e BDNS_ZONES=$zone -e BDNS_NETWORK=regtest \
  -e BLOGS_STREAMS=example_app_qzxkvbmwtr=open \
  -e BORG_HALLS=example_qzxkvbmwtr -e BORG_STATE_DIR=$state/borg \
  -e BSECRET_CRYPTS=example_hmqzvtkwrx -e BSECRET_STATE_DIR=$state/bsecret \
  -e BSTORE_BUCKETS=photos_hmqzvtkwrx -e BSTORE_STATE_DIR=$state/bstore \
  -e BWEB_SITES=$site \
  -e OVERLAY_CHAIN_TRACKER_URL="http://127.0.0.1:$CHAIN_PORT" \
  -e OVERLAY_CHAIN_NETWORK=all \
  -e OVERLAY_GENESIS_HASH=0000000000000000000000000000000000000000000000000000000000000000 \
  -e OVERLAY_TOPICS_DYNAMIC_FILE=$state/topics.json \
  "$IMAGE" >/dev/null

host=http://127.0.0.1:$ENGINE_PORT
code=
for _ in $(seq 1 300); do
  code=$(curl -s -o "$work/readyz.json" -w '%{http_code}' "$host/readyz" || true)
  [ "$code" = 200 ] && break
  [ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ] || fail "the host stopped"
  sleep 0.1
done
[ "$code" = 200 ] || fail "readyz answered '$code', want 200"
echo "readyz $code $(cat "$work/readyz.json")"

curl -sf "$host/listTopicManagers" >"$work/topics.json"
for t in tm_demo tm_bbox_support_qzxkvbmwtr tm_log_example_app_qzxkvbmwtr tm_borg_example_qzxkvbmwtr \
  tm_bsecret_example_hmqzvtkwrx tm_bstore_photos_hmqzvtkwrx tm_finger "$zone_topic" "$site_topic"; do
  grep -q "\"$t\"" "$work/topics.json" || fail "the host does not serve $t"
done
echo "topic managers: $(grep -o '"tm_[a-z0-9_]*"' "$work/topics.json" | sort -u | paste -sd' ' -)"
curl -sf "$host/metrics" | grep '^overlay_go_build_info' || fail "no build info metric"

# The healthcheck the image declares runs inside it and turns healthy.
for _ in $(seq 1 60); do
  health=$(docker inspect -f '{{.State.Health.Status}}' "$name")
  [ "$health" = healthy ] && break
  sleep 1
done
[ "$health" = healthy ] || fail "the image healthcheck is '$health'"
echo "healthcheck $health"

say "done"

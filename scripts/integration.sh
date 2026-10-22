#!/bin/sh
# Integration test against a real MongoDB: a one-node replica set (the
# overlay-admission-v1 path needs multi-document transactions) in docker on
# THIS machine, removed afterwards whatever happens.
#
#   scripts/integration.sh            # uses mongo:$MONGO_TAG on 127.0.0.1:$MONGO_PORT
set -eu
MONGO_TAG=${MONGO_TAG:-9.0.4}
MONGO_PORT=${MONGO_PORT:-27047}
NAME=${NAME:-goengine-mongo-it}

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM
cleanup

docker run -d --name "$NAME" --network host "mongo:$MONGO_TAG" \
    --replSet rs0 --port "$MONGO_PORT" --bind_ip 127.0.0.1 >/dev/null
i=0
until docker exec "$NAME" mongosh --quiet --port "$MONGO_PORT" --eval 'db.runCommand({ping:1}).ok' >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -lt 60 ] || { echo "mongod did not start" >&2; docker logs "$NAME" >&2; exit 1; }
    sleep 1
done
docker exec "$NAME" mongosh --quiet --port "$MONGO_PORT" --eval \
    "rs.initiate({_id:'rs0',members:[{_id:0,host:'127.0.0.1:$MONGO_PORT'}]})" >/dev/null
i=0
until [ "$(docker exec "$NAME" mongosh --quiet --port "$MONGO_PORT" --eval 'db.hello().isWritablePrimary')" = "true" ]; do
    i=$((i + 1)); [ "$i" -lt 60 ] || { echo "no primary" >&2; exit 1; }
    sleep 1
done

export OVERLAY_TEST_MONGO_URI="mongodb://127.0.0.1:$MONGO_PORT/?replicaSet=rs0"
export OVERLAY_TEST_MONGO_CONTAINER="$NAME"
GOWORK=off go test -tags integration -count=1 -v ./integration/ "$@"

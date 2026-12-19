# Quickstart: the engine on one machine

The engine running with an application module, a zone published to it and
read back, on one machine in about five minutes, with no coin, no Docker
and no other service: a private regtest chain stands in for the network
and for the header source.

| Step | What happens |
| --- | --- |
| 0 | Build the engine; install `bdns` and `devchain` |
| 1 | Start the stand-in chain and the engine |
| 2 | Make a home and fund it with coin that is not money |
| 3 | Create a zone: the engine does not carry its topics yet, and says so |
| 4 | Ask the engine for the zone's topics (topics on demand) |
| 5 | Put records in the zone and read them back, verified |
| 6 | Prove a name is in the zone, and prove another is not |
| 7 | Read the engine's own count of what it admitted |
| 8 | Restart the engine: the store, the ask and the zone are kept |

You need [Go](https://go.dev/dl/) 1.27.4 or later, `curl` and this
repository. The application is [bdns](https://github.com/lightwebinc/bdns)
(DNS zones as chains of tokens), one of the modules this binary mounts;
its command and its stand-in chain are installed from its release.

`scripts/quickstart.sh` runs every step below and checks each result;
`make quickstart-check` builds the engine and runs it, and so does CI.

**What this is not.** `devchain` has no proof of work and no peers:
nothing it mines is money and its proofs mean nothing outside it. Here the
engine reads its headers from it and takes submissions straight from the
client. In a deployment the header source is
[overlay-bridge](https://github.com/lightwebinc/overlay-bridge)'s header
store, and objects arrive through the bridge from the delivery fabric
([README](README.md), "Run it"). Everything here listens on loopback.

## 0. Build, and the tools

```sh
make build                                   # ./overlay-engine
mkdir -p /tmp/engine-quickstart/bin && export GOBIN=/tmp/engine-quickstart/bin
go install github.com/lightwebinc/bdns/cmd/bdns@v0.17.0 github.com/lightwebinc/bdns/cmd/devchain@v0.17.0
export PATH=$PWD:$GOBIN:$PATH
cd /tmp/engine-quickstart
```

## 1. The chain and the engine

```sh
devchain -listen 127.0.0.1:8480 &

cat > engine.env <<ENV
OVERLAY_LISTEN=127.0.0.1
OVERLAY_PORT=8280
OVERLAY_MODULES=anytx,bdns
OVERLAY_TOPICS=tm_demo
OVERLAY_ANYTX_TOPICS=tm_demo
OVERLAY_STORE_INDEX=pebble://$PWD/store/index
OVERLAY_STORE_BLOBS=file://$PWD/store/blobs
OVERLAY_CHAIN_TRACKER_URL=http://127.0.0.1:8480
OVERLAY_CHAIN_NETWORK=all
OVERLAY_GENESIS_HASH=0000000000000000000000000000000000000000000000000000000000000000
OVERLAY_TOPICS_DYNAMIC_FILE=$PWD/store/topics.json
OVERLAY_TOPICS_DYNAMIC_KEYS=OVERLAY_TOPICS,BDNS_ZONES
BDNS_NETWORK=regtest
ENV
mkdir -p store
env $(cat engine.env) overlay-engine &

curl -s http://127.0.0.1:8280/readyz
curl -s http://127.0.0.1:8280/listTopicManagers
```

| Setting | Why |
| --- | --- |
| `OVERLAY_MODULES=anytx,bdns` | Two of the compiled-in modules: the reference module on `tm_demo`, and bdns with no zone yet |
| `OVERLAY_STORE_*` | The index (Pebble) and the BEEF blobs (files) under `./store` |
| `OVERLAY_CHAIN_TRACKER_URL` | The header source: `GET /v1/tip` and `GET /v1/root/<height>` |
| `OVERLAY_CHAIN_NETWORK=all`, `OVERLAY_GENESIS_HASH` | A regtest-style chain: every script rule from block 0. The hash scopes the store; any 64 hex characters name a private chain |
| `OVERLAY_TOPICS_DYNAMIC_*` | Lets a local application ask for topics, here bdns zones, without a restart |
| `BDNS_NETWORK=regtest` | The activation heights bdns runs an unmined token's scripts under: a low-height chain takes regtest's, or a signed origin state is refused `script` under mainnet's |

## 2. A home, and its funding

```sh
export BDNS_HOME=$PWD/owner
bdns init -network regtest -chain asset:http://127.0.0.1:8480 \
  -settle rpc:http://127.0.0.1:8480/rpc -headers http://127.0.0.1:8480 \
  -hosts http://127.0.0.1:8280
bdns fund -blocks 101
bdns pool
```

`fund -blocks` is coinbase: only on a regtest chain you run.

## 3. A zone the engine does not carry yet

```sh
bdns create -domain example.com | tee create.txt
```

`create` mints the zone's two chains and prints their topics and the
`BDNS_ZONES` line a host's configuration takes. The engine answers 400,
`this host does not carry: tm_bdns_...`: it admits nothing on a topic it
was not configured or asked to carry. The command keeps the state.

## 4. Ask the engine for the topics

```sh
zones=$(sed -n 's/^hosts      BDNS_ZONES=//p' create.txt)
topics=$(sed -n 's/^topic      //p' create.txt | paste -sd, -)
curl -s -X POST http://127.0.0.1:8280/admin/topics -H 'content-type: application/json' -d "{
  \"id\": \"example.com\", \"ttl_seconds\": 3600,
  \"settings\": {\"OVERLAY_TOPICS\": [\"${topics//,/\",\"}\"], \"BDNS_ZONES\": [\"${zones//,/\",\"}\"]}}"
bdns confirm
```

The answer comes once the engine serves the topics (`"rebuilt":["bdns"]`,
and `held_ms`, how long admissions waited for the reload), with no restart.
`confirm` sends the kept state again, and the engine admits it. An ask has
a lifetime (`ttl_seconds`); a permanent zone goes in the engine's
configuration instead (`OVERLAY_TOPICS` and `BDNS_ZONES`,
[docs/configuration.md](docs/configuration.md)).

## 5. Records, read back

```sh
bdns set @ 3600 NS ns1.example.net.
bdns set www 300 A 192.0.2.1
bdns show
```

Each `set` is one signed state. The engine verifies it by SPV against the
header source, the bdns topic manager checks the application's rules, and
the store keeps the output and its BEEF. `show` reads the zone back through
`POST /lookup` and verifies every token on this machine.

## 6. Present, and absent

```sh
bdns prove www A            # present, with the records
bdns prove nothing-here     # absent: no record of any type
```

## 7. The engine's own view

```sh
curl -s http://127.0.0.1:8280/metrics | grep '^overlay_go_admissions_total'
overlay-engine store stats -engine http://127.0.0.1:8280
```

## 8. A restart

```sh
kill %2 && wait %2
env $(cat engine.env) overlay-engine &
bdns show
```

The index, the blobs and the ask (`store/topics.json`) are on disk; the
bdns module rebuilds its index from the store's rows at start.

## Clean up

```sh
kill %1 %2
cd / && rm -r /tmp/engine-quickstart
```

## What changes in a deployment

| Here | In a deployment |
| --- | --- |
| `devchain` as the header source | the host's header daemon, [bheaderd](https://github.com/lightwebinc/bheader), one per host (`OVERLAY_CHAIN_TRACKER_URL=http://127.0.0.1:8090`), following several header sources, the block-header lane among them ([docs/configuration.md](docs/configuration.md#the-header-source)) |
| the client submits to the engine | objects arrive through overlay-bridge from the delivery fabric; clients publish through the bridge's facade |
| `OVERLAY_CHAIN_NETWORK=all` | `main` or `test` |
| one host | several hosts carrying the same topics, each repaired from its peers by catch-up ([docs/catch-up.md](docs/catch-up.md)) |
| an ask with a lifetime | topics in the env file, or asks refreshed by the application that uses them |
| no backups | checkpoints ([docs/storage.md](docs/storage.md), "Backup and restore") |

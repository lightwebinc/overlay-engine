# overlay-engine

[![CI](https://github.com/lightwebinc/overlay-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/overlay-engine/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/overlay-engine)](https://github.com/lightwebinc/overlay-engine/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/overlay-engine.svg)](https://pkg.go.dev/github.com/lightwebinc/overlay-engine)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/overlay-engine)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> [!WARNING]
> **Experimental software.** overlay-engine is part of [bstack](https://github.com/lightwebinc/bstack),
> the applications and patterns built on [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast).
> It is published to be built on and improved. Configuration, the store's
> format and the module contract may change between releases; pin an exact
> version. See [Limits](#limits).

A Go overlay host for the BSV blockchain. It runs the engine of
[go-overlay-services](https://github.com/bsv-blockchain/go-overlay-services)
at a released tag (v1.3.11), unmodified: no fork, no patch, no `replace`.
Around that engine this repository adds what a host needs to run it in
production: storage, verification, application modules, repair between
hosts, backups and metrics. It serves BRC-22 `POST /submit` and BRC-24
`POST /lookup` at the root, in the same wire shapes as hosts built on
overlay-express (the TypeScript reference host is
[overlay-blueprints](https://github.com/lightwebinc/overlay-blueprints)).

It never propagates: no advertiser, no SHIP or SLAP trackers, no
broadcaster. Objects reach every host through a delivery fabric, landed by
[overlay-bridge](https://github.com/lightwebinc/overlay-bridge); the engine
admits and indexes.

![overlay-engine is one overlay host: it admits and indexes the objects that overlay-bridge and clients hand it, with its modules, its store, a header source and peer hosts.](docs/figures/overlay-host.svg)

## What is in the box

| Piece | What | Where |
| --- | --- | --- |
| the engine | go-overlay-services `pkg/core/engine` v1.3.11 as released: admission, spends, lookups, the GASP types | a dependency (`go.mod`) |
| storage | the engine's `Storage` on an index (Pebble, or SQLite) and BEEF blobs as files; retention, checkpoints, restore, gc, a CLI | `pkg/store`, [docs/storage.md](docs/storage.md) |
| verification | every object verified by SPV with overlay-bridge `pkg/spv` (set through the engine's `Verifier` hook), against a header source read over HTTP | `internal/host`, `internal/pipeline`, `internal/tracker` |
| modules | topic managers and lookup services written to an engine-neutral contract (bcommon `module`), compiled in and chosen by configuration | `pkg/module`, `modules/`, [docs/modules.md](docs/modules.md) |
| topics without a restart | a reload of the topic settings, and topics a local application asks for on demand | `internal/host`, [docs/configuration.md](docs/configuration.md) |
| catch-up | what a host missed, pulled from its peers: GASP for most topics, ordered replay by the module for chains of tokens | `internal/catchup`, [docs/catch-up.md](docs/catch-up.md) |
| metrics | `overlay_go_*`: per-stage admission time, per-object work, CPU, storage, catch-up; each module's own families | `internal/metrics`, [docs/metrics.md](docs/metrics.md) |

## Try it

[QUICKSTART.md](QUICKSTART.md): the engine on one machine in about five
minutes, with a stand-in chain and the bdns module: a zone published to it,
read back, proven, and kept across a restart. No coin, no Docker, no other
service. `make quickstart-check` runs it, and so does CI.

## Build

```console
$ make build              # ./overlay-engine (static)
$ make verify             # gofmt, vet, go.mod tidy, tests under -race, third-party licenses
$ make integration        # the whole host end to end, file-backed store, no other service
$ make quickstart-check   # QUICKSTART.md, run end to end and checked
$ make image-check        # the container image, started and checked
```

Go 1.27.4 or later. Linux is the tested platform. A release carries no
binaries: build from source, or run the container image (below). Tags
before v0.24.0 need a module that is not public: build v0.24.0 or later.

## Container image

`ghcr.io/lightwebinc/overlay-engine:<version>`, published from each
version tag for linux/amd64 and linux/arm64: the host with every module
above compiled in, borg version 2 among them. It runs as uid 65532, keeps
its state on the volume `/var/lib/overlay-engine`, serves port 8280 and
declares a healthcheck on `/readyz`.

```sh
docker run -d -p 8280:8280 -v engine:/var/lib/overlay-engine \
  -e OVERLAY_MODULES=borg -e OVERLAY_TOPICS=tm_borg_example_qzxkvbmwtr \
  -e BORG_HALLS=example_qzxkvbmwtr -e BORG_STATE_DIR=/var/lib/overlay-engine/borg \
  -e OVERLAY_CHAIN_TRACKER_URL=http://headers.example.com:8090 \
  ghcr.io/lightwebinc/overlay-engine:<version>
```

The contract, a compose example and the check CI runs (`make image-check`):
[docs/container.md](docs/container.md).

## Run it

The engine needs a store and a header source; everything is environment
variables ([docs/configuration.md](docs/configuration.md)).

```sh
OVERLAY_TOPICS=tm_example_a,tm_example_b \
OVERLAY_STORE_INDEX=pebble:///var/lib/overlay-engine/index \
OVERLAY_STORE_BLOBS=file:///var/lib/overlay-engine/blobs \
OVERLAY_CHAIN_TRACKER_URL=http://127.0.0.1:8090 \
./overlay-engine
```

| Part | What |
| --- | --- |
| a header source | `OVERLAY_CHAIN_TRACKER_URL`: an origin that answers `GET /v1/tip` (`{"height"}`) and `GET /v1/root/<height>` (`{"merkleRoot"}`, 404 for a height it does not hold). The host's header daemon ([bheaderd](https://github.com/lightwebinc/bheader), `http://127.0.0.1:8090`) and overlay-bridge's header API serve both from headers they checked themselves ([configuration](docs/configuration.md#the-header-source)) |
| a delivery path | overlay-bridge in front: it hands each delivered object to `POST /submit`, and publishes client submissions once for every host. Without one, the engine holds only what clients submit to it directly |
| modules | `OVERLAY_MODULES` (default `anytx`, the reference module, which admits every output). Every carried topic is managed by exactly one mounted module |
| peers | `OVERLAY_GASP_PEERS`, optional: other hosts carrying the same topics, to repair from |

`GET /healthz`, `GET /readyz` and `GET /metrics` are on the same port
(8280). `overlay-engine store stats` looks inside a store.

## Documentation

| If you want to | Read |
| --- | --- |
| Try it on one machine | [QUICKSTART.md](QUICKSTART.md) |
| Run it in a container or a compose project | [docs/container.md](docs/container.md) |
| Configure it: every variable, ports, the HTTP routes and their answers, reload, topics on demand | [docs/configuration.md](docs/configuration.md) |
| Write a module and mount it | [docs/modules.md](docs/modules.md), `modules/example` |
| Operate the store: durability, retention, backup and restore, gc, the CLI | [docs/storage.md](docs/storage.md) |
| Understand repair between hosts | [docs/catch-up.md](docs/catch-up.md) |
| Read the metrics, and profile | [docs/metrics.md](docs/metrics.md) |
| Let the engine skip scripts the bridge already ran | [docs/bridge-trust.md](docs/bridge-trust.md) |

## Modules

The binary compiles these in; `OVERLAY_MODULES` chooses which a host
mounts. Each application module is a thin adapter over the `module`
package of its own repository, at the version `go.mod` pins.

| Module | Application | Repository |
| --- | --- | --- |
| `anytx` | the reference module: admits every output, answers by outpoint | `modules/anytx` |
| `bbox` | message boxes | [bbox](https://github.com/lightwebinc/bbox) |
| `bdns` | DNS zones published by their owners | [bdns](https://github.com/lightwebinc/bdns) |
| `blogs` | append-only streams (logs) | [blogs](https://github.com/lightwebinc/blogs) |
| `borg` | organizations: membership, groups, key rotation | [borg](https://github.com/lightwebinc/borg) |
| `bsecret` | secrets whose hosts hold only ciphertext | [bsecret](https://github.com/lightwebinc/bsecret) |
| `bstore` | storage with competing providers | [bstore](https://github.com/lightwebinc/bstore) |
| `bweb` | websites | [bweb](https://github.com/lightwebinc/bweb) |
| `finger` | what a name claims about itself | [bfinger](https://github.com/lightwebinc/bfinger) |

Topics, lookup services and settings of each: [docs/modules.md](docs/modules.md),
"Mounted modules".

**Your own module.** A module is a Go package that registers a factory in
`init`; a binary mounts the modules it imports. `modules/example` is a
complete one (a topic manager, a lookup service, a restore), run end to end
by `integration/example_test.go`. [docs/modules.md](docs/modules.md) walks
through it. The binary is `pkg/host` (`host.Main`) and its imports, so a
binary that mounts yours is a `main.go` of a few lines in a repository of
your own.

## Limits

| Limit | Note |
| --- | --- |
| No propagation | By design. A host alone, with no bridge in front and no peers, holds only what is submitted to it |
| No authentication or TLS | `/submit` and `/lookup` answer any caller; the `/admin` routes answer loopback only; the GASP routes answer an allow list. Put a reverse proxy in front for anything else |
| Modules are compiled in | Go has no runtime loading worth using here: another module is another binary |
| Durability window | By default the index syncs every 100 ms: a power loss loses at most that, and catch-up brings it back from peers. `OVERLAY_STORE_WAL_SYNC_MS=0` syncs every batch |
| Catch-up carries unspent outputs only | No comparison of confirmed history (BASM). A topic whose application forbids unordered sync is repaired by its module's ordered replay ([docs/catch-up.md](docs/catch-up.md), "Ordered replay" and "Limits") |
| One blob file per transaction | A packed blob store is designed and not built ([docs/storage.md](docs/storage.md)) |
| The module contract is v0 | bcommon `module` and the modules pin exact versions and move together |

## Security

Report a vulnerability privately: [SECURITY.md](SECURITY.md).

## License

Apache-2.0 (see [LICENSE](LICENSE)). Third-party dependencies and the
attribution their licenses require are in [NOTICE](NOTICE) and
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY), which is generated from what
the binary links. There is no license check in this software and no call
home.

# The container image

`ghcr.io/lightwebinc/overlay-engine:<version>` is the host with every
module this repository compiles in (README, "Modules"), at the versions
that release's `go.mod` pins. It is the host for borg version 2 and the
other Go modules in a container or a compose project; borg's TypeScript
host carries version 1 only.

A version tag `vX.Y.Z` publishes `X.Y.Z` and moves `latest`, for
linux/amd64 and linux/arm64, with build provenance, an SPDX SBOM and a
cosign signature (keyless, GitHub OIDC). Run a host by digest. Nothing
else publishes an image; a pull request builds it and runs the check
below.

## The contract

| What | Value |
| --- | --- |
| Command | `/usr/local/bin/overlay-engine` (the entrypoint): `version`, `store <cmd>`, `fund` and `withdraw` as for the binary |
| User | uid and gid 65532 |
| Volume | `/var/lib/overlay-engine`: the index, the BEEF blobs, each module's state directory, the topics asked for on demand. The image carries it empty, owned by 65532, mode 0700, so a new named volume starts writable. A bind mount keeps the host directory's owner: make it writable by 65532 |
| Port | 8280 (`OVERLAY_PORT`): `/submit`, `/lookup`, the GASP routes, `/healthz`, `/readyz`, `/metrics`. A module's terms route (`<MODULE>_LISTEN`) is a port you choose and publish |
| Set by the image | `OVERLAY_STORE_INDEX=pebble:///var/lib/overlay-engine/index`, `OVERLAY_STORE_BLOBS=file:///var/lib/overlay-engine/blobs` |
| Required from you | `OVERLAY_TOPICS`, `OVERLAY_CHAIN_TRACKER_URL`, `OVERLAY_MODULES` (default `anytx`) and each mounted module's settings ([configuration.md](configuration.md), [modules.md](modules.md)) |
| State directories | Put each module's `<MODULE>_STATE_DIR` under the volume, `/var/lib/overlay-engine/<module>`, and `OVERLAY_TOPICS_DYNAMIC_FILE` too |
| Healthcheck | `wget` of `http://127.0.0.1:${OVERLAY_PORT}/readyz` every 10 s: healthy once the store and the header source answer. It reads `OVERLAY_PORT` from the container environment and asks loopback: set the port there (not only in `OVERLAY_ENV_FILE`), and keep `OVERLAY_LISTEN` on all addresses or loopback, or the container shows unhealthy |
| Licenses | `/usr/share/doc/overlay-engine/` (LICENSE, NOTICE, LICENSE-THIRD-PARTY) |

The runtime is Alpine, not distroless: a compose healthcheck needs a shell
and `wget`, and the CA bundle serves an `https` header source or peer.

## A borg host

```sh
docker volume create engine
docker run -d --name engine -p 8280:8280 -v engine:/var/lib/overlay-engine \
  -e OVERLAY_MODULES=borg \
  -e OVERLAY_TOPICS=tm_borg_example_qzxkvbmwtr \
  -e BORG_HALLS=example_qzxkvbmwtr \
  -e BORG_STATE_DIR=/var/lib/overlay-engine/borg \
  -e OVERLAY_CHAIN_TRACKER_URL=http://headers.example.com:8090 \
  ghcr.io/lightwebinc/overlay-engine:<version>
curl -s http://127.0.0.1:8280/readyz
```

The header source is the host's header daemon or overlay-bridge's header
API ([configuration.md](configuration.md), "The header source"). Halls and
the other borg settings: borg `docs/host.md`.

In a compose project, a stand-in chain such as a `devchain` service is the
header source, with `OVERLAY_CHAIN_NETWORK=all` and an
`OVERLAY_GENESIS_HASH` (QUICKSTART.md, step 1), and the engine's own
healthcheck gates the services that need it:

```yaml
services:
  engine:
    image: ghcr.io/lightwebinc/overlay-engine:<version>
    volumes: [engine:/var/lib/overlay-engine]
    environment:
      OVERLAY_MODULES: borg,bsecret
      OVERLAY_TOPICS: tm_borg_example_qzxkvbmwtr,tm_bsecret_example_hmqzvtkwrx
      BORG_HALLS: example_qzxkvbmwtr
      BORG_STATE_DIR: /var/lib/overlay-engine/borg
      BSECRET_CRYPTS: example_hmqzvtkwrx
      BSECRET_STATE_DIR: /var/lib/overlay-engine/bsecret
      OVERLAY_CHAIN_TRACKER_URL: http://devchain:8480
      OVERLAY_CHAIN_NETWORK: all
      OVERLAY_GENESIS_HASH: "0000000000000000000000000000000000000000000000000000000000000000"
  client:            # a service that uses the host
    depends_on:
      engine: {condition: service_healthy}
volumes:
  engine: {}
```

## The check

`make image-check` builds the image and runs `scripts/image-check.sh`, and
so does CI on every pull request and before a tag publishes: borg's
`devchain` (at the version `go.mod` pins) as the header source, every
compiled-in module mounted on a named volume, `/readyz` 200, every
module's topic served, and the image healthcheck healthy. It needs Docker,
Go and `curl`, and ports 8480 and 8280 free (`CHAIN_PORT`, `ENGINE_PORT`).

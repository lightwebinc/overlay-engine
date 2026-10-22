# overlay-engine

The Go overlay host: [go-overlay-services](https://github.com/bsv-blockchain/go-overlay-services)
v1.3.8 on its MongoDB storage (`overlay-admission-v1`), with
[overlay-bridge](https://github.com/lightwebinc/overlay-bridge) `pkg/spv` as the
only verifier and the bridge's header store as the chain tracker. It replaces
the TypeScript host (`overlay-blueprints`) path for path: BRC-22 `POST /submit`
and BRC-24 `POST /lookup` at the root, the same wire shapes, `/healthz`,
`/readyz`, `/metrics`.

Status: **P2 skeleton** of the Go engine migration (1bsv-ops
`docs/integration/overlay/go-engine-migration.md`). One reference module
(`anytx`); application modules arrive from P3 (bstore first).

```sh
make build            # ./overlay-engine
make verify           # gofmt, vet, unit tests under -race, license file current
make integration      # MongoDB 9 replica set in docker on this machine, removed after
```

- [docs/configuration.md](docs/configuration.md): environment, ports, MongoDB
- [docs/metrics.md](docs/metrics.md): `overlay_go_*`, R1 to R3
- [docs/modules.md](docs/modules.md): writing a topic manager / lookup module
- Upstream behavior the host works around or records: 1bsv-ops `docs/integration/overlay/go-engine-migration.md` §13
- [third_party/FORK.md](third_party/FORK.md): the one-patch engine fork

License: Apache-2.0 (LICENSE). Third-party licenses: NOTICE, LICENSE-THIRD-PARTY.

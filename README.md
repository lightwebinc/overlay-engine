# overlay-engine

The Go overlay host: [go-overlay-services](https://github.com/bsv-blockchain/go-overlay-services)
v1.3.8 (one-patch fork) on its own storage (a Pebble or SQLite index and BEEF
blobs as files, `pkg/store`), with
[overlay-bridge](https://github.com/lightwebinc/overlay-bridge) `pkg/spv` as the
only verifier and the bridge's header store as the chain tracker. It replaces
the TypeScript host (`overlay-blueprints`) path for path: BRC-22 `POST /submit`
and BRC-24 `POST /lookup` at the root, the same wire shapes, `/healthz`,
`/readyz`, `/metrics`.

Status: **P3** of the Go engine migration (1bsv-ops
`docs/integration/overlay/go-engine-migration.md`): storage per ruling R-h
(index/blob split, MongoDB retired), application modules on the bcommon
contract: the reference module `anytx`, bsecret's Go module
(`modules/bsecret`, from `github.com/lightwebinc/bsecret/module`) and
bstore's (`modules/bstore`, from `github.com/lightwebinc/bstore/module`) and
blogs' (`modules/blogs`, from `github.com/lightwebinc/blogs/module`),
mounted together with `OVERLAY_MODULES=anytx,blogs,bsecret,bstore`
([docs/modules.md](docs/modules.md)).

```sh
make build            # ./overlay-engine
make verify           # gofmt, vet, unit tests under -race, license file current
make integration      # the whole host end to end, file-backed store, no daemon
./overlay-engine store stats   # look inside a store (docs/storage.md)
```

- [docs/configuration.md](docs/configuration.md): environment, ports, responses
- [docs/storage.md](docs/storage.md): the store, durability, retention, backup, the CLI
- [docs/metrics.md](docs/metrics.md): `overlay_go_*`, R1 to R3, storage
- [docs/modules.md](docs/modules.md): writing a topic manager / lookup module
- Upstream behavior the host works around or records: 1bsv-ops `docs/integration/overlay/go-engine-migration.md` §13
- [third_party/FORK.md](third_party/FORK.md): the one-patch engine fork

License: Apache-2.0 (LICENSE). Third-party licenses: NOTICE, LICENSE-THIRD-PARTY.

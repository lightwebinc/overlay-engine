# overlay-engine

The Go overlay host: [go-overlay-services](https://github.com/bsv-blockchain/go-overlay-services)
v1.3.9 (one-patch fork) on its own storage (a Pebble or SQLite index and BEEF
blobs as files, `pkg/store`), with
[overlay-bridge](https://github.com/lightwebinc/overlay-bridge) `pkg/spv` as the
only verifier and the bridge's header store as the chain tracker. It replaces
the TypeScript host (`overlay-blueprints`) path for path: BRC-22 `POST /submit`
and BRC-24 `POST /lookup` at the root, the same wire shapes, `/healthz`,
`/readyz`, `/metrics`.

Status: **P5** of the Go engine migration (1bsv-ops
`docs/integration/overlay/go-engine-migration.md`): the TypeScript host is
retired and this host is the only engine on the lab; storage per ruling R-h
(index/blob split, MongoDB retired), application modules on the bcommon
contract: the reference module `anytx`, bsecret's Go module
(`modules/bsecret`, from `github.com/lightwebinc/bsecret/module`) and
bstore's (`modules/bstore`, from `github.com/lightwebinc/bstore/module`),
blogs' (`modules/blogs`, from `github.com/lightwebinc/blogs/module`) and
bfinger's (`modules/finger`, from `github.com/lightwebinc/bfinger/module`),
bbox's (`modules/bbox`, from `github.com/lightwebinc/bbox/module`),
borg's (`modules/borg`, from `github.com/lightwebinc/borg/module`) and
bchat's (`modules/bchat`, from `github.com/lightwebinc/bchat/module`),
mounted together with `OVERLAY_MODULES=anytx,bbox,bchat,blogs,borg,bsecret,bstore,bweb,finger`
([docs/modules.md](docs/modules.md)). Catch-up: GASP between hosts, pulling
what a host missed from `OVERLAY_GASP_PEERS` every interval and serving the
two peer routes, on every topic but the replay-only chains
([docs/catch-up.md](docs/catch-up.md)).

```sh
make build            # ./overlay-engine
make verify           # gofmt, vet, unit tests under -race, license file current
make integration      # the whole host end to end, file-backed store, no daemon
./overlay-engine store stats   # look inside a store (docs/storage.md)
```

- [docs/configuration.md](docs/configuration.md): environment, ports, responses
- [docs/storage.md](docs/storage.md): the store, durability, retention (by block depth, and of anytx topics), checkpoints with the modules' state and restore, gc, the CLI
- [docs/catch-up.md](docs/catch-up.md): GASP catch-up between hosts, what it carries and never carries
- [docs/metrics.md](docs/metrics.md): `overlay_go_*`, R1 to R3, storage, catch-up
- [docs/modules.md](docs/modules.md): writing a topic manager / lookup module
- [docs/bridge-trust.md](docs/bridge-trust.md): the bridge's SPV marker, what an accepted one skips (the scripts) and what still runs
- Upstream behavior the host works around or records: 1bsv-ops `docs/integration/overlay/go-engine-migration.md` §13
- [third_party/FORK.md](third_party/FORK.md): the one-patch engine fork

## Private modules

Some modules the host mounts live in private repositories (today bchat, bstore and bweb).
Nothing of theirs is copied here; `go` fetches them from GitHub.

- Locally: your own git credentials for github.com (for example
  `gh auth setup-git`) and `GOPRIVATE=github.com/lightwebinc/*`, which the
  Makefile sets; `go env -w` it for plain `go` commands.
- CI: `.github/workflows/ci.yml` lists the repositories in `private-modules`.
  Each job mints a token from the org's read-only CI App
  (`INFRA_APP_ID` / `INFRA_APP_PRIVATE_KEY`), Contents read on exactly those
  repositories, revoked when the job ends. A new private module needs its
  repository added to that App's installation (an org owner) and to the list.

License: Apache-2.0 (LICENSE). Third-party licenses: NOTICE, LICENSE-THIRD-PARTY.

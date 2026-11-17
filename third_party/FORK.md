# go-overlay-services fork

`third_party/go-overlay-services` is `github.com/bsv-blockchain/go-overlay-services`
**v1.3.9** (published 2026-11-14), reduced to the packages this host builds
(`pkg/core/...`, `pkg/storage/...`, no tests), with **one patch**. `go.mod`
points the module at it with a `replace` directive, so every import keeps the
upstream path.

## The patch

`go-overlay-services.patch`, in `pkg/core/engine/engine.go`:

- an optional exported FIELD `Engine.Verifier func(ctx, tx, txid) error`;
- `verifyTransaction` calls it when set, and upstream's `spv.Verify` otherwise.

Nothing else differs. A nil `Verifier` is upstream's behavior byte for byte.

## Why a fork

Owner rule (2026-09-23): fork only where a needed signal exists solely inside
the engine. This is one. `Engine.verifyTransaction` calls go-sdk v1.7.2
`spv.Verify(ctx, tx, e.ChainTracker, nil)` unconditionally, on every submit and
on every mode, and the verifier cannot be chosen from outside:

1. Ruling R-g: the overlay plane's finality policy is `ignore`. Committed-record
   carriers are non-final by design (nLockTime 4102444800), and v1.7.2
   `spv.Verify` refuses them with no switch for finality alone. Unpatched, the
   Go engine would refuse every carrier the TypeScript engine admits.
2. The design (go-engine-migration.md) makes `overlay-bridge` `pkg/spv` the one
   Go verifier. Running it in the host AND letting the engine run `spv.Verify`
   would execute every script twice, which defeats the < 1 ms target and makes
   the R1 stage histogram meaningless.

Rejected alternatives: a chain tracker embedding go-sdk's
`GullibleHeadersClient` (skips finality but still runs every script twice);
attaching synthetic merkle paths so `spv.Verify` skips unmined transactions
(stores false proofs); reimplementing the private admission plan builder in
the host (copies about 400 lines of engine logic instead of 8).

A FIELD, never a new `Config` member or constructor argument: an upstream
release that adds a `Config` field cannot silently re-position ours.

## Rebuilding on a new upstream tag

```sh
third_party/rebuild.sh v1.3.9   # copies from the module cache, applies the patch
make verify
```

Fork the version you run, not upstream HEAD. Offer the hook upstream as an ask
(an injectable verifier on `Engine`); drop the fork when a release carries it.

## License

Upstream is under the Apache License 2.0 from v1.3.9 (it was under the Open BSV
License Version 5 through v1.3.8). `go-overlay-services/LICENSE`, `NOTICE` and
`PATENTS` are upstream's, reproduced unmodified, and the fork stays under
upstream's license. Statement of modification: Lightweb Inc. modified
`pkg/core/engine/engine.go` as described above (first on 2026-10-22, re-applied
unchanged to v1.3.9), and removed test files and packages this host does not
build. Between v1.3.8 and v1.3.9 upstream changed no file under `pkg/core` or
`pkg/storage` that this host builds.

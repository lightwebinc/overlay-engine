# bstore's Go module, copied

`third_party/bstore` is `github.com/lightwebinc/bstore` at the version
`go.mod` requires (today the pseudo-version of commit `72e4c7e`), reduced to
the two packages this host builds, `module/` and `storerec/` (no tests), with
its `go.mod`, `LICENSE` and `NOTICE`. `go.mod` points the module at it with
a `replace` directive, so every import keeps the upstream path. Nothing is
patched.

Why a copy: bstore is a private repository and the CI runners fetch modules
only through the public proxy, with no token, so a build that resolves
bstore from GitHub fails there (bsecret, public, needs no copy). The copy
goes when bstore's module is fetchable from CI (the module made public, or
a read token for the runners); then drop the `replace` and this directory.

To move the pin: `go get github.com/lightwebinc/bstore@<commit>` with read
access (`GOPRIVATE=github.com/lightwebinc/bstore`), then
`third_party/rebuild-bstore.sh`, which copies the required version from the
module cache, and update the commit named above.

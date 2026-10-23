# blogs' Go module, copied

`third_party/blogs` is `github.com/lightwebinc/blogs` at the version
`go.mod` requires (today the pseudo-version of commit `cd10d1f`), reduced to
the two packages this host builds, `module/` and `internal/logrec/` (no
tests), the transaction vectors the integration test reads
(`testdata/vectors/transaction-v1.json`), and its `go.mod`, `LICENSE` and
`NOTICE`. `go.mod` points the module at it with a `replace` directive, so
every import keeps the upstream path. Nothing is patched.

Why a copy: blogs is a private repository until its public release, and the
CI runners fetch modules only through the public proxy, with no token, so a
build that resolves blogs from GitHub fails there. The copy goes when blogs'
module is fetchable from CI (the repository made public, or a read token
for the runners); then drop the `replace` and this directory, as for
bstore (BSTORE.md).

To move the pin: `go get github.com/lightwebinc/blogs@<commit>` with read
access (`GOPRIVATE=github.com/lightwebinc/blogs`), then
`third_party/rebuild-blogs.sh`, which copies the required version from the
module cache, and update the commit named above.

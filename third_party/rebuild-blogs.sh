#!/bin/sh
# Copy blogs' Go overlay module (module/ and internal/logrec/, no tests, and
# the transaction vectors the integration test reads) at the version go.mod
# requires from the module cache into third_party/blogs. blogs is a private
# repository the CI runners cannot fetch; see BLOGS.md. Usage:
# third_party/rebuild-blogs.sh (fetching it needs read access to
# lightwebinc/blogs, GOPRIVATE set).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
dst="$here/blogs"
ver=$(cd "$here/.." && GOWORK=off go list -m -f '{{.Version}}' github.com/lightwebinc/blogs)
GOFLAGS=-mod=mod GOWORK=off GOPRIVATE=github.com/lightwebinc/blogs go mod download "github.com/lightwebinc/blogs@$ver"
src=$(GOWORK=off go env GOMODCACHE)/github.com/lightwebinc/blogs@$ver
tmp=$(mktemp -d)
cp "$src/go.mod" "$src/LICENSE" "$src/NOTICE" "$tmp/"
for d in module internal/logrec; do
    mkdir -p "$tmp/$d"
    find "$src/$d" -maxdepth 1 -type f -name '*.go' ! -name '*_test.go' -exec cp {} "$tmp/$d/" \;
done
mkdir -p "$tmp/testdata/vectors"
cp "$src/testdata/vectors/transaction-v1.json" "$tmp/testdata/vectors/"
chmod -R u+w "$tmp"
if [ -d "$dst" ]; then mv "$dst" "$dst.old" && find "$dst.old" -delete; fi
mv "$tmp" "$dst"
echo "copied blogs $ver into third_party/blogs; update BLOGS.md"

#!/bin/sh
# Copy bstore's Go overlay module (module/ and storerec/, no tests) at the
# version go.mod requires from the module cache into third_party/bstore.
# bstore is a private repository the CI runners cannot fetch; see
# BSTORE.md. Usage: third_party/rebuild-bstore.sh
# (fetching it needs read access to lightwebinc/bstore, GOPRIVATE set).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
dst="$here/bstore"
ver=$(cd "$here/.." && GOWORK=off go list -m -f '{{.Version}}' github.com/lightwebinc/bstore)
GOFLAGS=-mod=mod GOWORK=off GOPRIVATE=github.com/lightwebinc/bstore go mod download "github.com/lightwebinc/bstore@$ver"
src=$(GOWORK=off go env GOMODCACHE)/github.com/lightwebinc/bstore@$ver
tmp=$(mktemp -d)
cp "$src/go.mod" "$src/LICENSE" "$src/NOTICE" "$tmp/"
for d in module storerec; do
    mkdir -p "$tmp/$d"
    find "$src/$d" -maxdepth 1 -type f -name '*.go' ! -name '*_test.go' -exec cp {} "$tmp/$d/" \;
done
chmod -R u+w "$tmp"
if [ -d "$dst" ]; then mv "$dst" "$dst.old" && find "$dst.old" -delete; fi
mv "$tmp" "$dst"
echo "copied bstore $ver into third_party/bstore; update BSTORE.md"

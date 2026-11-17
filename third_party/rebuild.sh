#!/bin/sh
# Re-vendor go-overlay-services at a tag from the module cache and re-apply the
# fork patch. Usage: third_party/rebuild.sh v1.3.9
set -eu
tag=${1:?usage: rebuild.sh <tag>}
here=$(cd "$(dirname "$0")" && pwd)
dst="$here/go-overlay-services"
GOFLAGS=-mod=mod GOWORK=off go mod download "github.com/bsv-blockchain/go-overlay-services@$tag"
src=$(GOWORK=off go env GOMODCACHE)/github.com/bsv-blockchain/go-overlay-services@$tag
tmp=$(mktemp -d)
cp "$src/go.mod" "$src/go.sum" "$src/LICENSE" "$src/README.md" "$tmp/"
# From v1.3.9 upstream is Apache-2.0 and ships a NOTICE and a PATENTS file;
# section 4(d) has the NOTICE travel with the code, so both are kept.
for f in NOTICE PATENTS; do
    if [ -f "$src/$f" ]; then cp "$src/$f" "$tmp/"; fi
done
(cd "$src" && find pkg/core pkg/storage -type f -name '*.go' ! -name '*_test.go' \
    ! -path '*/internal/mongotest/*' ! -path '*/testdata/*' ! -path '*/tests/*') |
while read -r f; do
    mkdir -p "$tmp/$(dirname "$f")"
    cp "$src/$f" "$tmp/$f"
done
chmod -R u+w "$tmp"
(cd "$tmp" && patch -p0 < "$here/go-overlay-services.patch")
mv "$dst" "$dst.old" && mv "$tmp" "$dst" && chmod -R u+w "$dst.old" && find "$dst.old" -delete
echo "vendored go-overlay-services $tag with the fork patch; update FORK.md"

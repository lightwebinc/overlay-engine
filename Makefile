BIN      := overlay-engine
PKG      := ./...
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.Version=$(VERSION)

# Every target runs with the Go workspace OFF, so a local build resolves
# modules from go.mod exactly as CI does.
export GOWORK = off
# Private lightwebinc modules come straight from GitHub with your own git
# credentials, never through the public proxy (README "Private modules").
export GOPRIVATE ?= github.com/lightwebinc/*

.PHONY: all build test race verify vet fmt fmt-check licences licences-update integration clean help ci

all: build

build:                 ## build overlay-engine (static, linux)
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/overlay-engine

test:                  ## unit tests
	go test -count=1 $(PKG)

race:                  ## unit tests under -race
	go test -race -count=1 $(PKG)

integration:           ## the whole host end to end (file-backed store, stand-in header API)
	go test -race -count=1 -v ./integration/

verify: fmt-check vet race licences   ## what CI runs

ci: verify

vet:                   ## go vet
	go vet $(PKG)

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "unformatted:"; echo "$$out"; exit 1; fi

licences:              ## fail if LICENSE-THIRD-PARTY is stale
	python3 scripts/gen-third-party-licenses.py . --check

licences-update:
	python3 scripts/gen-third-party-licenses.py .

clean:
	rm -f $(BIN)

help:
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST) | sort

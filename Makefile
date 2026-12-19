BIN      := overlay-engine
PKG      := ./...
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.Version=$(VERSION)

# Every target runs with the Go workspace OFF, so a local build resolves
# modules from go.mod exactly as CI does.
export GOWORK = off

.PHONY: all build test race verify vet fmt fmt-check tidy-check licences licences-update integration quickstart-check image image-check clean help ci

all: build

build:                 ## build overlay-engine (static, linux)
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/overlay-engine

test:                  ## unit tests
	go test -count=1 $(PKG)

race:                  ## unit tests under -race
	go test -race -count=1 $(PKG)

integration:           ## the whole host end to end (file-backed store, stand-in header API)
	go test -race -count=1 -v ./integration/

quickstart-check: build   ## QUICKSTART.md, run end to end and checked
	scripts/quickstart.sh

IMAGE ?= overlay-engine:local

image:                 ## the container image (Dockerfile), loaded as $(IMAGE)
	docker buildx build --load --build-arg VERSION=$(VERSION) -t $(IMAGE) .

image-check: image     ## the image started on a stand-in chain, every module mounted, readyz checked
	IMAGE=$(IMAGE) WANT_VERSION=$(VERSION) scripts/image-check.sh

verify: fmt-check vet tidy-check race licences   ## what CI runs

ci: verify

vet:                   ## go vet
	go vet $(PKG)

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "unformatted:"; echo "$$out"; exit 1; fi

tidy-check:            ## fail if go.mod or go.sum is not tidy
	go mod tidy -diff

licences:              ## fail if LICENSE-THIRD-PARTY is stale
	python3 scripts/gen-third-party-licenses.py . --check

licences-update:
	python3 scripts/gen-third-party-licenses.py .

clean:
	rm -f $(BIN)

help:
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST) | sort

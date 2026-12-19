#
# Multi-stage Dockerfile for overlay-engine: the host with every module
# cmd/overlay-engine compiles in (anytx, bbox, bdns, blogs, borg, bsecret,
# bstore, bweb, finger), at the versions go.mod pins. OVERLAY_MODULES
# chooses which a container mounts. It is the one host that runs borg
# version 2: borg's TypeScript host carries version 1 only.
#
# One static binary at /usr/local/bin/overlay-engine. The state (the index,
# the BEEF blobs, each module's state directory, the topics asked for on
# demand) lives under /var/lib/overlay-engine, a volume. Configuration is
# environment variables (docs/configuration.md); the image sets only the
# store's two locations, inside that volume. README.md, "Container image",
# has a run line.

# The builder runs on the build machine's own platform and cross-compiles to
# the target's, so an arm64 image needs no emulation. Pinned by digest; its
# toolchain may lead go.mod's floor, so the stdlib that ships is the one
# scanning sees.
FROM --platform=$BUILDPLATFORM ghcr.io/lightwebinc/mirror/golang:1.27-alpine@sha256:c17e914e455e30cd311e75543dfd07947c6b9a361af4c43a258cb3a73778cd99 AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
ARG VERSION=dev
# The platform BuildKit is building for. Declared without a value: a
# default here would replace BuildKit's value, and every platform's image
# would carry a binary for the default architecture.
ARG TARGETOS
ARG TARGETARCH
ARG TARGETPLATFORM
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out /state/overlay-engine; \
    CGO_ENABLED=0 GOWORK=off GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -buildvcs=false \
        -ldflags "-s -w -X main.Version=${VERSION}" \
        -o /out/overlay-engine ./cmd/overlay-engine; \
    # Refuse an image whose binary is not for its platform: the ELF \
    # machine (bytes 18-19) must match TARGETPLATFORM, read apart from \
    # the TARGETARCH the build used. \
    case "${TARGETPLATFORM}" in linux/amd64*) want='3e 00';; linux/arm64*) want='b7 00';; \
      *) echo "unsupported TARGETPLATFORM '${TARGETPLATFORM}'" >&2; exit 1;; esac; \
    got=$(od -An -tx1 -j18 -N2 /out/overlay-engine | xargs); \
    [ "$got" = "$want" ] || { echo "/out/overlay-engine: ELF machine '$got', want '$want' for ${TARGETPLATFORM}" >&2; exit 1; }

# Alpine, not distroless: a compose healthcheck (and the one below) needs a
# shell and wget. It carries the CA bundle for https header sources and
# peers. No RUN in this stage, so an image for another architecture builds
# without emulation.
FROM ghcr.io/lightwebinc/mirror/alpine:3.25@sha256:1f043cb11109a67b89e210794c26ecc45b125b97fe0b24643e46460284462b03
COPY --from=builder /out/ /usr/local/bin/

# The licenses travel with the image. The binary statically contains its
# dependencies (go-sdk among them, whose license requires its own text in
# any copy), and static linking leaves those files behind.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/overlay-engine/

# The state directory exists in the image, owned by the user the host runs
# as and mode 0700, so a new named volume mounted there starts writable. A
# bind mount keeps the host directory's owner: make it writable by uid
# 65532, or run with --user.
COPY --from=builder --chown=65532:65532 --chmod=0700 /state/overlay-engine /var/lib/overlay-engine
USER 65532:65532
VOLUME ["/var/lib/overlay-engine"]

# The store inside the volume: the two settings without which the host
# refuses to start, and the only ones the image sets. Everything else
# (topics, modules, the header source, each module's state directory under
# /var/lib/overlay-engine/<module>) comes from the deployment.
ENV OVERLAY_STORE_INDEX=pebble:///var/lib/overlay-engine/index \
    OVERLAY_STORE_BLOBS=file:///var/lib/overlay-engine/blobs

# Submit, lookup, the GASP routes, /healthz, /readyz and /metrics. A
# module's terms route (<MODULE>_LISTEN) is a port the deployment chooses.
EXPOSE 8280

# Ready: the store and the header source both answer.
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --start-interval=1s --retries=3 \
    CMD wget -q -O /dev/null "http://127.0.0.1:${OVERLAY_PORT:-8280}/readyz" || exit 1

ARG VERSION=dev
LABEL org.opencontainers.image.title="overlay-engine" \
      org.opencontainers.image.description="Go overlay host for the BSV blockchain, with the bstack modules compiled in" \
      org.opencontainers.image.source="https://github.com/lightwebinc/overlay-engine" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

ENTRYPOINT ["/usr/local/bin/overlay-engine"]

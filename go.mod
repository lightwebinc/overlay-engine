module github.com/lightwebinc/overlay-engine

go 1.27.4

// go-overlay-services v1.3.10 is the first release with Engine.Verifier, the
// hook this host sets to its own verifier (internal/host); v1.3.11 also uses
// it for GASP graph validation and completes a synced graph from storage when
// an unproven output spends an output this host already stores. It requires
// go-sdk v1.7.8 or later; this binary builds on v1.7.12.

require (
	github.com/bsv-blockchain/go-overlay-services v1.3.11
	github.com/bsv-blockchain/go-sdk v1.7.12
	github.com/cockroachdb/pebble/v2 v2.1.7
	github.com/lightwebinc/bbox v0.10.1
	github.com/lightwebinc/bcommon v0.53.1-0.20261218002820-865fbe17f7b4
	github.com/lightwebinc/bdns v0.16.3
	github.com/lightwebinc/bfinger v0.13.1
	github.com/lightwebinc/blogs v0.9.1
	github.com/lightwebinc/borg v0.13.1-0.20261218143556-faa009205d22
	github.com/lightwebinc/bsecret v0.10.0
	github.com/lightwebinc/bstore v0.48.1
	github.com/lightwebinc/bweb v0.18.2
	github.com/lightwebinc/overlay-bridge v0.19.2
	github.com/prometheus/client_golang v1.25.0
	modernc.org/sqlite v1.64.0
)

require (
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/RaduBerinde/axisds v0.1.0 // indirect
	github.com/RaduBerinde/btreemap v0.0.0-20250419174037-3d62b7205d54 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cockroachdb/crlib v0.0.0-20241112164430-1264a2edc35b // indirect
	github.com/cockroachdb/errors v1.11.3 // indirect
	github.com/cockroachdb/logtags v0.0.0-20230118201751-21c54148d20b // indirect
	github.com/cockroachdb/redact v1.1.5 // indirect
	github.com/cockroachdb/swiss v0.0.0-20260820225851-333444432258 // indirect
	github.com/cockroachdb/tokenbucket v0.0.0-20230807174530-cc333fc44b06 // indirect
	github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/getsentry/sentry-go v0.27.0 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/snappy v0.0.5-0.20231225225746-43d5d4cd4e0e // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/kylelemons/godebug v1.1.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/minio/minlz v1.0.1-0.20250507153514-87eb42fe8882 // indirect
	github.com/mrz1836/go-whatsonchain v1.4.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/rogpeppe/go-internal v1.9.0 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/exp v0.0.0-20230626212559-97b1e661b5df // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

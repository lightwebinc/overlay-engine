module github.com/lightwebinc/overlay-engine

go 1.27.2

require (
	github.com/bsv-blockchain/go-overlay-services v1.3.8
	github.com/bsv-blockchain/go-sdk v1.7.2
	github.com/cockroachdb/pebble/v2 v2.1.7
	github.com/lightwebinc/bcommon v0.30.0
	github.com/lightwebinc/blogs v0.5.1-0.20261023194445-cd10d1f81ff2
	github.com/lightwebinc/bsecret v0.6.2-0.20261023011358-97d41a3045fb
	github.com/lightwebinc/bstore v0.10.4-0.20261023152717-72e4c7e47b2e
	github.com/lightwebinc/overlay-bridge v0.4.1
	github.com/prometheus/client_golang v1.25.0
	modernc.org/sqlite v1.61.0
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
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/getsentry/sentry-go v0.27.0 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/snappy v0.0.5-0.20231225225746-43d5d4cd4e0e // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.1 // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/kylelemons/godebug v1.1.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/minio/minlz v1.0.1-0.20250507153514-87eb42fe8882 // indirect
	github.com/mrz1836/go-whatsonchain v1.3.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/rogpeppe/go-internal v1.9.0 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/exp v0.0.0-20230626212559-97b1e661b5df // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	modernc.org/libc v1.79.0 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

// bcommon pins go-sdk v1.7.1; this module builds on v1.7.2 (the higher of
// the two is selected). A known skew: bcommon moves its pin when it adopts
// overlay-bridge pkg/spv's finality policy.
//
// The engine is a fork carrying one patch (an injectable verifier). See
// third_party/FORK.md.
replace github.com/bsv-blockchain/go-overlay-services => ./third_party/go-overlay-services

// bstore is private and the CI runners cannot fetch it: its module/ and
// storerec/ at the required version are copied here. See
// third_party/BSTORE.md.
replace github.com/lightwebinc/bstore => ./third_party/bstore

// blogs is private until its release and the CI runners cannot fetch it:
// its module/ and internal/logrec/ at the required version are copied here.
// See third_party/BLOGS.md.
replace github.com/lightwebinc/blogs => ./third_party/blogs

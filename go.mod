module github.com/lightwebinc/overlay-engine

go 1.27.2

require (
	github.com/bsv-blockchain/go-overlay-services v1.3.8
	github.com/bsv-blockchain/go-sdk v1.7.2
	github.com/lightwebinc/bcommon v0.26.0
	github.com/lightwebinc/overlay-bridge v0.4.1
	github.com/prometheus/client_golang v1.25.0
	go.mongodb.org/mongo-driver/v2 v2.9.2
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.1 // indirect
	github.com/kylelemons/godebug v1.1.0 // indirect
	github.com/mrz1836/go-whatsonchain v1.3.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	github.com/xdg-go/pbkdf2 v1.0.0 // indirect
	github.com/xdg-go/scram v1.2.0 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	github.com/youmark/pkcs8 v0.0.0-20240726163527-a2c0da244d78 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// bcommon pins go-sdk v1.7.1; this module builds on v1.7.2 (the higher of
// the two is selected). A known skew: bcommon moves its pin when it adopts
// overlay-bridge pkg/spv's finality policy.
//
// The engine is a fork carrying one patch (an injectable verifier). See
// third_party/FORK.md.
replace github.com/bsv-blockchain/go-overlay-services => ./third_party/go-overlay-services

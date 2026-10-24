# Configuration

All configuration is environment variables, read once at start. Names match
the TypeScript host's (`OVERLAY_*`) where the meaning is the same. A malformed
value stops the host with exit status 2 before the port opens.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OVERLAY_TOPICS` | required | Topics carried, comma list. No empty or repeated entry. |
| `OVERLAY_MODULES` | `anytx` | Compiled-in modules to mount, in order. Every carried topic must be managed by exactly one. |
| `OVERLAY_ANYTX_TOPICS` | all carried | Topics the `anytx` reference module manages, when another module manages the rest. |
| `BLOGS_*` | see blogs `docs/host.md` | Read by the `blogs` module when `OVERLAY_MODULES` names it: the streams and their producer policy (`BLOGS_STREAMS`), and retention (`BLOGS_KEEP_DAYS` with `BLOGS_STATE_DIR` on local disk). No terms route. |
| `BSECRET_*` | see bsecret `docs/host.md` | Read by the `bsecret` module when `OVERLAY_MODULES` names it: the crypts, the state directory (local disk), the header source, retention, the terms route (`BSECRET_LISTEN`, prices, payee key, budgets), private crypts, payment acceptance, and the rows journal's group commit window (`BSECRET_JOURNAL_SYNC_MS`, default 100 ms). |
| `BSTORE_*` | see bstore `docs/host.md` | Read by the `bstore` module when `OVERLAY_MODULES` names it: the buckets, the served chains, the state directory (local disk), the header source, the retention floors, the terms route (`BSTORE_LISTEN`, 8294 on a Go host beside the TypeScript host's 8094; prices, payee key, budgets), payment acceptance, and the rows journal's group commit window (`BSTORE_JOURNAL_SYNC_MS`, default 100 ms). |
| `OVERLAY_LISTEN` | `0.0.0.0` | HTTP listen address. |
| `OVERLAY_PORT` | `8280` | HTTP port (submit, lookup, health, metrics). |
| `OVERLAY_STORE_INDEX` | required | Index URL: `pebble:///dir` or `sqlite:///file.db` (docs/storage.md). |
| `OVERLAY_STORE_BLOBS` | required | Blob URL: `file:///dir`. |
| `OVERLAY_STORE_WAL_SYNC_MS` | `100` | Pebble write-ahead log sync interval; 0 syncs every batch. Loss on power failure is bounded by it (ruling R-j). |
| `OVERLAY_STORE_BLOB_FSYNC` | `false` | fsync each BEEF file before its rename. |
| `OVERLAY_STORE_CACHE_MB` | `256` | Index cache (8 to 65536). |
| `OVERLAY_STORE_RETENTION_BLOCKS` | `0` (off) | Unlink the BEEF of transactions spent and proven this many blocks below the tip. |
| `OVERLAY_STORE_RETENTION_INTERVAL_SECONDS` | `3600` | Retention pass interval. |
| `OVERLAY_STORE_BACKUP_DIR` | unset | Absolute directory `POST /admin/checkpoint` (loopback only) writes checkpoints under; unset leaves the route unserved. |
| `OVERLAY_CHAIN_TRACKER_URL` | required | overlay-bridge header API origin, for example `http://127.0.0.1:9178`. |
| `OVERLAY_CHAIN_NETWORK` | `main` | `main`, `test` or `all` (every script rule active from block 0: a regtest-style chain such as the lab's). |
| `OVERLAY_GENESIS_HASH` | main/test genesis | Required for `all`. Scopes the store: an index created for another genesis refuses to open. |
| `OVERLAY_SPV_FINALITY` | `ignore` | `ignore` (ruling R-g: committed-record carriers are non-final by design) or `require`. |
| `OVERLAY_VERIFY_TIMEOUT_MS` | `5000` | Bound on one verification. |
| `OVERLAY_MIN_FEE_SAT_PER_KB` | `0` | Fee floor on the subject. 0 measures the fee stage and refuses nothing (the TypeScript engine checks no fee). |
| `OVERLAY_TRUST_BRIDGE_VERIFY` | `false` | Honor the bridge's SPV marker on `POST /submit` ([bridge-trust.md](bridge-trust.md)): a loopback submission whose marker checks under the key skips its scripts; everything else runs. Requires `OVERLAY_BRIDGE_MARKER_KEY_FILE`. |
| `OVERLAY_BRIDGE_MARKER_KEY_FILE` | unset | Absolute path of the marker key the bridge's `-verify-marker-key` names (at least 32 bytes, mode 0600, readable by this host's user). A key that cannot be read stops the host (exit status 2). |
| `OVERLAY_SIG_VERIFIER` | `decred` | The secp256k1 ECDSA verifier behind go-sdk's hooks, for every signature the host checks (scripts and modules' field signatures): `decred` (overlay-bridge `pkg/secpverify`, decred's secp256k1, the same verdicts; about 23% less per signature, 29% per P2PKH input) or `sdk` (go-sdk's built-in path). Shown as `sig_verifier` on `overlay_go_build_info`. |
| `OVERLAY_RECONCILE_DEPTH` | `10` | Heights below the tip whose roots are re-read into `ReconcileMerkleRoot` on each new tip; 0 disables. |
| `OVERLAY_RECONCILE_POLL_SECONDS` | `30` | Tip poll interval. |
| `OVERLAY_PPROF_LISTEN` | unset (off) | Loopback `host:port` (`127.0.0.1`, `::1` or `localhost`) serving `net/http/pprof` under `/debug/pprof/`; any other host is refused. While set, block profiling records a blocking event of 10 us or more always and a shorter one in proportion, and one mutex contention event in 10 (docs/metrics.md, Profiling). |
| `OVERLAY_GASP_PEERS` | unset (no pull) | Peer hosts to pull missing objects from ([catch-up.md](catch-up.md)), comma list of origins (`http://host:port`, no path). Every carried topic but the replay-only ones is pulled from every peer. |
| `OVERLAY_GASP_INTERVAL_SECONDS` | `60` | Pull interval (5 to 86400). A round also runs once at start, when the host is ready. |
| `OVERLAY_GASP_CONCURRENCY` | `4` | Missing objects fetched at once per pull (1 to 64); they are admitted one at a time, in the peer's order. |
| `OVERLAY_GASP_ALLOW` | loopback and the peers' addresses | Who may call the GASP peer routes: comma list of addresses or prefixes (`192.0.2.22`, `192.0.2.0/24`). A list given replaces the default, loopback included. |
| `OVERLAY_GASP_SERVE_PER_SEC` | `2000` | Requests a second each allowed caller may make of the peer routes, bursts of twice that; all callers together get twice the rate. Past it: 429 with `Retry-After`. |
| `OVERLAY_REPLAY` | `true` | Ordered replay of the topics GASP never carries ([catch-up.md](catch-up.md), "Ordered replay"): with peers, each such topic whose module is a replayer is walked from every peer in every round. `false` leaves them to the applications' own fill. |
| `OVERLAY_REPLAY_QUESTIONS` | `256` | Questions one call of a module's replayer may ask the peer (1 to 100000). |
| `OVERLAY_REPLAY_OBJECTS` | `256` | Objects one call may answer (1 to 100000). |
| `OVERLAY_REPLAY_ROUND_QUESTIONS` | `1024` | Questions one topic's replay may ask one peer in a round (1 to 10000000); a walk past it goes on from its cursor next round, and the round counts `incomplete`. |
| `OVERLAY_GASP_SHED_URL` | unset | The bridge's `/metrics` (`http://127.0.0.1:9179/metrics`). When set, a round also runs right after the bridge stops shedding deliveries (`overlay_bridge_feed_total{outcome="shed"}` rose, then held for one 10 s read). |

## Responses

| Route | Status | When |
| --- | --- | --- |
| `POST /submit` | 200 | The bare STEAK map, `{topic: {outputsToAdmit, coinsToRetain, coinsRemoved?}}`; a duplicate answers empty arrays for the topic, as the TypeScript host does |
| | 400 | Bad `x-topics`, a topic not carried, empty body, unparsable BEEF, SPV or fee refusal |
| | 413 | Body over 64 MiB |
| | 503 + `Retry-After` | SPV reached no verdict (tracker down, header not yet received, deadline) or storage did not settle in time. Not a verdict on the object: send it again. |
| | 500 | Anything else from the engine or storage |
| `POST /lookup` | 200 | `{type: "output-list", outputs: [{beef: [bytes], outputIndex}]}` (BEEF as a JSON byte array, as the TypeScript engine sends it) or `{type: "freeform", result}` |
| | 400 / 413 | Malformed question, unknown service, lookup error / question over 64 KiB |
| `POST /admin/checkpoint` | 200 | `{"name": "<one path component>"}` from loopback: `{"dir": ...}` written under `OVERLAY_STORE_BACKUP_DIR` |
| | 403 / 400 / 500 | Not loopback / bad name / the checkpoint failed |
| `POST /requestSyncResponse` | 200 | GASP list ([catch-up.md](catch-up.md)): header `x-bsv-topic`, body `{version, since, limit}` (limit 0 or over 10000 is 10000); answers `{UTXOList: [{txid, outputIndex, score}], since}`, the topic's unspent outputs with `score >= since`, in score order |
| `POST /requestForeignGASPNode` | 200 | GASP node: body `{graphID: "<txid>.<vout>", txid, outputIndex, metadata}`, `x-bsv-topic` optional (the TypeScript client sends none: the first topic holding `graphID` answers); answers `{graphID, rawTx, outputIndex, proof?}`, `rawTx` and `proof` (BRC-74) as hex |
| | 400 | Malformed body, a topic not carried, a replay-only topic, an output not held |
| | 403 / 413 / 429 + `Retry-After` / 500 | Caller not in `OVERLAY_GASP_ALLOW` / body over 64 KiB / request budget spent / storage failed |

Differences from the TypeScript host: engine and storage failures are 500 or
503 rather than 400; the GASP routes also answer 403 and 429; the other
`/admin/*` routes are not served (catch-up runs on its own schedule, so there
is no `/admin/startGASPSync`).

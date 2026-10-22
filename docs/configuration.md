# Configuration

All configuration is environment variables, read once at start. Names match
the TypeScript host's (`OVERLAY_*`) where the meaning is the same. A malformed
value stops the host with exit status 2 before the port opens.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OVERLAY_TOPICS` | required | Topics carried, comma list. No empty or repeated entry. |
| `OVERLAY_MODULES` | `anytx` | Compiled-in modules to mount, in order. Every carried topic must be managed by exactly one. |
| `OVERLAY_ANYTX_TOPICS` | all carried | Topics the `anytx` reference module manages, when another module manages the rest. |
| `OVERLAY_LISTEN` | `0.0.0.0` | HTTP listen address. |
| `OVERLAY_PORT` | `8280` | HTTP port (submit, lookup, health, metrics). |
| `OVERLAY_MONGO_URI` | required | MongoDB URI. The server must be a replica set member (`overlay-admission-v1` needs multi-document transactions). |
| `OVERLAY_MONGO_DATABASE` | `overlay` | Database. One writer per database: never point the TypeScript host or a second Go host at it. |
| `OVERLAY_MONGO_LEASE_SECONDS` | upstream (120) | How long an unresolved commit holds its operation before reconciliation may fence it aborted (31 to 86400). |
| `OVERLAY_CHAIN_TRACKER_URL` | required | overlay-bridge header API origin, for example `http://127.0.0.1:9178`. |
| `OVERLAY_CHAIN_NETWORK` | `main` | `main`, `test` or `all` (every script rule active from block 0: a regtest-style chain such as the lab's). Also names the storage scope. |
| `OVERLAY_GENESIS_HASH` | main/test genesis | Required for `all`. Scopes every stored record. |
| `OVERLAY_NODE_ID` | hostname | Storage scope node id. |
| `OVERLAY_SPV_FINALITY` | `ignore` | `ignore` (ruling R-g: committed-record carriers are non-final by design) or `require`. |
| `OVERLAY_VERIFY_TIMEOUT_MS` | `5000` | Bound on one verification. |
| `OVERLAY_MIN_FEE_SAT_PER_KB` | `0` | Fee floor on the subject. 0 measures the fee stage and refuses nothing (the TypeScript engine checks no fee). |
| `OVERLAY_RECONCILE_DEPTH` | `10` | Heights below the tip whose roots are re-read into `ReconcileMerkleRoot` on each new tip; 0 disables. |
| `OVERLAY_RECONCILE_POLL_SECONDS` | `30` | Tip poll interval. |

## Responses

| Route | Status | When |
| --- | --- | --- |
| `POST /submit` | 200 | The bare STEAK map, `{topic: {outputsToAdmit, coinsToRetain, coinsRemoved?}}` |
| | 400 | Bad `x-topics`, a topic not carried, empty body, unparsable BEEF, SPV or fee refusal |
| | 413 | Body over 64 MiB |
| | 503 + `Retry-After` | SPV reached no verdict (tracker down, header not yet received, deadline), storage unreachable, or a commit still pending. Not a verdict on the object: send it again. |
| | 500 | Anything else from the engine or storage |
| `POST /lookup` | 200 | `{type: "output-list", outputs: [{beef: [bytes], outputIndex}]}` (BEEF as a JSON byte array, as the TypeScript engine sends it) or `{type: "freeform", result}` |
| | 400 / 413 | Malformed question, unknown service, lookup error / question over 64 KiB |

Differences from the TypeScript host: engine and storage failures are 500 or
503 rather than 400; a duplicate answers the original receipt's STEAK rather
than empty arrays (go-engine-migration.md §13); GASP peer routes and `/admin/*` are not
served yet.

## MongoDB

One `mongod` per host, a replica set of one, bound to loopback, data on local
disk (on the lab, `/scratch`, never the NFS root). Backup is `mongodump
--archive` of the database; restore is `mongorestore --archive` (the
integration test restores under a new name and serves from it).

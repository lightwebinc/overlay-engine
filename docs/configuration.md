# Configuration

All configuration is environment variables, read at start. Names match
those of the TypeScript reference host,
[overlay-blueprints](https://github.com/lightwebinc/overlay-blueprints)
(`OVERLAY_*`), where the meaning is the same; "the TypeScript host" in
these documents is that one. A malformed
value stops the host with exit status 2 before the port opens. The topic
settings can be read again without a restart ([Reload](#reload)).

| Variable | Default | Meaning |
| --- | --- | --- |
| `OVERLAY_ENV_FILE` | unset | A file of `KEY=VALUE` lines laid over the environment, read at start and at every [reload](#reload). Point it at the unit's EnvironmentFile. |
| `OVERLAY_TOPICS` | required | Topics carried, comma list. No empty or repeated entry. |
| `OVERLAY_TOPICS_DYNAMIC_FILE` | unset | An absolute path the host owns (on its data disk) where the topics local applications ask for are kept ([Topics on demand](#topics-on-demand)). Unset: `/admin/topics` refuses asks. |
| `OVERLAY_TOPICS_DYNAMIC_KEYS` | `OVERLAY_TOPICS,OVERLAY_ANYTX_TOPICS` | The comma-list settings an ask may append to; add a module's list keys (`BSTORE_BUCKETS,BSTORE_SERVED`) to let applications ask for its topics. A host setting (`OVERLAY_*` beyond the two topic lists) is refused. |
| `OVERLAY_TOPICS_DYNAMIC_MAX` | `64` | The most asks kept. |
| `OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS` | `604800` | The longest lifetime an ask may have (7 days). Every ask has one. |
| `OVERLAY_MODULES` | `anytx` | Compiled-in modules to mount, in order. Every carried topic must be managed by exactly one. |
| `OVERLAY_ANYTX_TOPICS` | all carried | Topics the `anytx` reference module manages, when another module manages the rest. |
| `BBOX_*`, `BORG_*` | see bbox and borg `docs/host.md` | Read by the `bbox` and `borg` modules when `OVERLAY_MODULES` names them ([modules.md](modules.md), "Mounted modules"): the offices or halls, the state directory (local disk), the terms route (`<MODULE>_LISTEN`, prices, payee key, budgets), retention, and the rows journal's group commit window (`<MODULE>_JOURNAL_SYNC_MS`, default 100 ms). |
| `BLOGS_*` | see blogs `docs/host.md` | Read by the `blogs` module when `OVERLAY_MODULES` names it: the streams and their producer policy (`BLOGS_STREAMS`), and retention (`BLOGS_KEEP_DAYS` with `BLOGS_STATE_DIR` on local disk). No terms route. |
| `BSECRET_*` | see bsecret `docs/host.md` | Read by the `bsecret` module when `OVERLAY_MODULES` names it: the crypts, the state directory (local disk), the header source, retention, the terms route (`BSECRET_LISTEN`, prices, payee key, budgets), private crypts, payment acceptance, and the rows journal's group commit window (`BSECRET_JOURNAL_SYNC_MS`, default 100 ms). |
| `BSTORE_*` | see bstore `docs/host.md` | Read by the `bstore` module when `OVERLAY_MODULES` names it: the buckets, the served chains, the state directory (local disk), the header source, the retention floors, the terms route (`BSTORE_LISTEN`, port 8294 by default; prices, payee key, budgets), payment acceptance, and the rows journal's group commit window (`BSTORE_JOURNAL_SYNC_MS`, default 100 ms). |
| `BDNS_*`, `BWEB_*` | see [modules.md](modules.md) | Read by the `bdns` and `bweb` modules when `OVERLAY_MODULES` names them: the zones or sites (`BDNS_ZONES`, `BWEB_SITES`), the header source proofs are checked against (`<MODULE>_HEADERS_URL`; unset, `OVERLAY_CHAIN_TRACKER_URL`), the largest BEEF taken (`<MODULE>_MAX_BEEF`), the chain source an ordered replay reads a chain's first token's parent from (`BDNS_CHAIN`; `BWEB_ASSET_URL` or `BWEB_CHAIN`), and bdns's network, whose activation heights an unmined token's scripts run under (`BDNS_NETWORK`: `main` by default; `regtest` on a low-height chain). |
| `OVERLAY_LISTEN` | `0.0.0.0` | HTTP listen address. |
| `OVERLAY_PORT` | `8280` | HTTP port (submit, lookup, health, metrics). |
| `OVERLAY_STORE_INDEX` | required | Index URL: `pebble:///dir` or `sqlite:///file.db` (docs/storage.md). |
| `OVERLAY_STORE_BLOBS` | required | Blob URL: `file:///dir`. |
| `OVERLAY_STORE_WAL_SYNC_MS` | `100` | Pebble write-ahead log sync interval; 0 syncs every batch. Loss on power failure is bounded by it. |
| `OVERLAY_STORE_BLOB_FSYNC` | `false` | fsync each BEEF file before its rename (about 1.5 ms an admission). Off, a power loss can leave torn blobs behind surviving rows; the next start sets them aside and lets catch-up or replay admit the objects again, where a peer or a replay source has them ([storage.md](storage.md), "Power loss and torn blobs"). |
| `OVERLAY_STORE_CACHE_MB` | `256` | Index cache (8 to 65536). |
| `OVERLAY_STORE_RETENTION_BLOCKS` | `0` (off) | Unlink the BEEF of transactions spent and proven this many blocks below the tip. |
| `OVERLAY_STORE_RETENTION_INTERVAL_SECONDS` | `3600` | Retention pass interval. |
| `OVERLAY_STORE_BACKUP_DIR` | unset | Absolute directory `POST /admin/checkpoint` (loopback only) writes checkpoints under; unset leaves the route unserved. |
| `OVERLAY_STATE_DIRS` | each mounted module's `<MODULE>_STATE_DIR` | The module state directories a checkpoint copies at the instant of the index and `store restore` puts back with it ([storage.md](storage.md), "Backup and restore"): `name=/abs/dir,...`, or `none`. They must not overlap each other, the store or the backup directory. |
| `OVERLAY_ANYTX_KEEP_TOPICS` | `tm_lab_*` | Globs naming the topics the anytx retention prunes; only topics anytx manages ([storage.md](storage.md), "Retention of anytx topics"). |
| `OVERLAY_ANYTX_KEEP_HOURS` | `24` | How long such a topic keeps a row after its admission (0 to 87600); 0 turns the retention off. Catch-up never pulls a peer's output older than that on those topics. |
| `OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS` | `3600` | Retention pass interval (60 to 86400), the first pass one interval after start. |
| `OVERLAY_CHAIN_TRACKER_URL` | required | The header source: an origin that answers `GET /v1/tip` (`{"height"}`) and `GET /v1/root/<height>` (`{"merkleRoot"}`, 404 for a height it does not hold). The host's header daemon ([bheaderd](https://github.com/lightwebinc/bheader), for example `http://127.0.0.1:8090`) and overlay-bridge's header API (for example `http://127.0.0.1:9178`) serve both. Every module that has no header source of its own (`<MODULE>_HEADERS_URL`) checks proofs against the same one. See [the header source](#the-header-source). |
| `OVERLAY_CHAIN_NETWORK` | `main` | `main`, `test` or `all` (every script rule active from block 0: a regtest-style chain). |
| `OVERLAY_GENESIS_HASH` | main/test genesis | Required for `all`. Scopes the store: an index created for another genesis refuses to open. |
| `OVERLAY_SPV_FINALITY` | `ignore` | `ignore` (committed-record carriers are non-final by design) or `require`. |
| `OVERLAY_VERIFY_TIMEOUT_MS` | `5000` | Bound on one verification. |
| `OVERLAY_MIN_FEE_SAT_PER_KB` | `0` | Fee floor on the subject. 0 measures the fee stage and refuses nothing (the TypeScript engine checks no fee). |
| `OVERLAY_TRUST_BRIDGE_VERIFY` | `false` | Honor the bridge's SPV marker on `POST /submit` ([bridge-trust.md](bridge-trust.md)): a loopback submission whose marker checks under the key skips its scripts; everything else runs. Requires `OVERLAY_BRIDGE_MARKER_KEY_FILE`. |
| `OVERLAY_BRIDGE_MARKER_KEY_FILE` | unset | Absolute path of the marker key the bridge's `-verify-marker-key` names (at least 32 bytes, mode 0600, readable by this host's user). A key that cannot be read stops the host (exit status 2). |
| `OVERLAY_SUBMIT_PER_SEC` | `10000` | Requests a second each remote client may make of `POST /submit`, bursts of twice that; 0 turns the request budget off ([Submit budget](#submit-budget)). Read at start. |
| `OVERLAY_SUBMIT_BYTES_PER_SEC` | `268435456` | Body bytes a second each remote client may send to `POST /submit` (256 MiB), bursts of twice that and never less than one 64 MiB body; 0 turns the byte budget off. Read at start. |
| `OVERLAY_SIG_VERIFIER` | `decred` | The secp256k1 ECDSA verifier behind go-sdk's hooks, for every signature the host checks (scripts and modules' field signatures): `decred` (overlay-bridge `pkg/secpverify`, decred's secp256k1, the same verdicts; about 23% less per signature, 29% per P2PKH input) or `sdk` (go-sdk's built-in path). Shown as `sig_verifier` on `overlay_go_build_info`. |
| `OVERLAY_RECONCILE_DEPTH` | `10` | Heights below the tip whose roots are re-read into `ReconcileMerkleRoot` on each new tip; 0 disables. |
| `OVERLAY_RECONCILE_POLL_SECONDS` | `30` | Tip poll interval. |
| `OVERLAY_PPROF_LISTEN` | unset (off) | Loopback `host:port` (`127.0.0.1`, `::1` or `localhost`) serving `net/http/pprof` under `/debug/pprof/`; any other host is refused. While set, block profiling records a blocking event of 10 us or more always and a shorter one in proportion, and one mutex contention event in 10 (docs/metrics.md, Profiling). |
| `OVERLAY_GASP_PEERS` | unset (no pull) | Peer hosts to pull missing objects from ([catch-up.md](catch-up.md)), comma list of origins (`http://host:port`, no path). Every carried topic but the replay-only ones is pulled from every peer. |
| `OVERLAY_GASP_INTERVAL_SECONDS` | `60` | Pull interval (5 to 86400). A round also runs once at start, when the host is ready. |
| `OVERLAY_GASP_CONCURRENCY` | `4` | Missing objects fetched at once per pull (1 to 64); they are admitted one at a time, in the peer's order. |
| `OVERLAY_GASP_ROUND_PER_PEER` | `8` | Pulls or replay walks of one peer a round runs at once, and the requests to that peer in flight (until the answer is read), whatever asks them: lists, the nodes a pull fetches, replay questions (1 to 64). Peers are worked independently, and one topic is never pulled or walked from two peers at once. `1` is one at a time for each peer ([catch-up.md](catch-up.md), "A round"). |
| `OVERLAY_GASP_ROUND_BUDGET` | `32` | Catch-up requests in flight to all peers together, and the pulls or walks running at once (1 to 1024). With `1`, a round asks one request at a time. |
| `OVERLAY_GASP_PEER_FAILURES` | `2` | Requests to one peer in a row with no answer (refused, reset, timed out after 30 s, an answer whose body stalls or breaks) after which the peer is set aside for the rest of the round: its requests in flight are ended, its remaining topics wait for the next round, which asks it again (1 to 1000). A 5xx is an answer: it fails its own pull only, unless as many topics met one and the peer answered nothing well in the round. |
| `OVERLAY_GASP_ALLOW` | loopback and the peers' addresses | Who may call the GASP peer routes: comma list of addresses or prefixes (`192.0.2.22`, `192.0.2.0/24`). A list given replaces the default, loopback included. |
| `OVERLAY_HOSTSTAMP_HOME` | `hoststamp` beside the index | Absolute directory of the [host stamp](#host-stamps) home. The engine opens it at start only when it exists; `overlay-engine fund` creates it. |
| `OVERLAY_HOSTSTAMP_SETTLE` | unset | With a home: where a new sheet of host stamps is mined, `rpc:URL`, `arcade:URL` or `arc:URL`. A home without it stays off, with a `HOST STAMPS OFF` warning. |
| `OVERLAY_HOSTSTAMP_CHAIN` | unset | With a home: the chain view a sheet's fate and a payment are asked of, for example `asset:http://node:8090` or `woc:main`. A home without it stays off, with a `HOST STAMPS OFF` warning. |
| `OVERLAY_HOSTSTAMP_MAX_AGE` | `0` (none) | The strictest door's host `MaxAge`, in blocks: the next sheet is minted ahead in time to replace one that would grow too old. |
| `OVERLAY_HOSTSTAMP_MIN_CONF` | `0` (none) | The strictest door's host `MinConf`: a sheet is not used before it has this many confirmations. |
| `OVERLAY_HOSTSTAMP_SATS` | `1` | Each host stamp's value, in satoshis. Raise it to at least the highest stamp floor on the path when a door charges more. Takes effect with the next sheet. |
| `OVERLAY_HOSTSTAMP_STAMPS` | `32` | Stamps per sheet, 1 to 1023. Takes effect with the next sheet. |
| `OVERLAY_GASP_SERVE_PER_SEC` | `2000` | Requests a second each allowed caller may make of the peer routes, bursts of twice that; all callers together get twice the rate. Past it: 429 with `Retry-After`. |
| `OVERLAY_REPLAY` | `true` | Ordered replay of the topics GASP never carries ([catch-up.md](catch-up.md), "Ordered replay"): with peers, each such topic whose module is a replayer is walked from every peer in every round. `false` leaves them to the applications' own fill. |
| `OVERLAY_REPLAY_QUESTIONS` | `256` | Questions one call of a module's replayer may ask the peer (1 to 100000). |
| `OVERLAY_REPLAY_OBJECTS` | `256` | Objects one call may answer (1 to 100000). |
| `OVERLAY_REPLAY_ROUND_QUESTIONS` | `1024` | Questions one topic's replay may ask one peer in a round (1 to 10000000); a walk past it goes on from its cursor next round, and the round counts `incomplete`. |
| `OVERLAY_GASP_SHED_URL` | unset | The bridge's `/metrics` (`http://127.0.0.1:9179/metrics`). When set, a round also runs right after the bridge stops shedding deliveries (`overlay_bridge_feed_total{outcome="shed"}` rose, then held for one 10 s read). |
| `OVERLAY_CATCHUP_HOLD` | `true` | With `OVERLAY_GASP_SHED_URL` set and peers configured, hold catch-up's admissions (GASP and ordered replay) while that bridge is under pressure ([catch-up.md](catch-up.md), "The hold"). `false` turns the hold off; without the URL there is none. |
| `OVERLAY_CATCHUP_HOLD_FILL_PERCENT` | `50` | Engine queue fill that holds (1 to 100): `overlay_bridge_engine_queue_depth` over `_capacity`, or `_bytes` over `_bytes_capacity` when the bridge has a byte bound, whichever is higher. A shed since the last read holds too. The hold ends after three reads in a row with no shed and the fill under half of this. |
| `OVERLAY_CATCHUP_HOLD_MAX_SECONDS` | `300` | Longest hold (1 to 86400). Past it catch-up runs under pressure until the pressure ends, so it never starves; keep it under the threshold of your alert on catch-up lag (15 minutes, say). |
| `OVERLAY_CATCHUP_HOLD_POLL_MS` | `1000` | How often the hold reads the bridge (100 to 60000). An unreadable bridge holds nothing. |

## The header source

`OVERLAY_CHAIN_TRACKER_URL` names one native header source, and the
engine's SPV verifier, GASP graph validation, the root reconciler and
retention all read it. On a host that runs a header daemon, name it
(`http://127.0.0.1:8090`) and leave the modules' `<MODULE>_HEADERS_URL`
unset (or set them to the same origin): the engine and its modules then
check against one chain, and a module never sees a block the engine's
verifier has not.

Another component on the host may take a new block before the header
source does: overlay-bridge takes headers off its lane as well as from the
daemon. A proof the source cannot confirm is therefore answered in two
steps. The source's tip is read fresh; a height above it, or within two
blocks of it with another root held there, is "not yet", never "invalid":
`POST /submit` answers 503, `overlay_go_verify_total{result="error",reason="not_yet"}`
counts it, and the submitter sends again (overlay-bridge retries a 5xx).
Below that the root is asked once more and its answer stands. A root that
matches costs one request, and is kept for 30 s only when it is at least
two blocks below the tip. The same "not yet" reaches catch-up and any other
caller of the engine's verifier as a retry, never as a refusal.

"Not yet" is bounded: a proof whose root is wrong near the tip is refused
once the source holds two more blocks. Until then overlay-bridge (v0.19.2)
sends it at most five times over about 20 s (`-engine-retries`, default 4,
waits of 2, 4, 6 and 8 s) and then drops it, counted; catch-up asks again
each round.

A source that cannot answer (down, or 503 before it has caught up) is a
tracker error: `POST /submit` answers 503, and `/readyz` 503 from the next
probe (every ten seconds) until it answers
again. There is no second source to fall back to: the verdict comes from one
chain.

## Reload

`SIGHUP` (`systemctl reload` with `ExecReload=/bin/kill -HUP $MAINPID`) or
`POST /admin/reload` (loopback only) reads `OVERLAY_ENV_FILE` again. When the
topics, the modules, or a setting a module reads (`BLOGS_STREAMS`,
`BSTORE_*` ...) changed, the host builds its next topic layer on the same
open store and serves it, with no restart: the process, its port, the store
and the bridge in front stay up, and a bridge run with `-topics-from engine`
follows within its next ask (`GET /listTopicManagers`).

1. The old layer's admissions are held and its work stopped. A module whose
   own settings did not change (every setting it read reads the same; for
   anytx, which follows the topic list, the list too) is kept as it runs: its
   managers, its lookups with their live indexes, its background work. Only
   the others stop (their rows journals close).
2. The next layer is built around the kept modules; only the rebuilt ones
   restore their indexes. Adding a topic for anytx restores nothing, and nor
   does adding or dropping a bstore bucket (below). The answer lists `rebuilt`. A module that
   says it takes a change of some of its settings in place
   (`module.Host.TakeChanges`) is neither stopped nor restored when only
   those changed: it keeps its index and its background work and applies the
   change itself, handed only the unspent rows of the topics the change adds.
   The answer lists it under `in_place`. bstore takes `BSTORE_BUCKETS`,
   `BSTORE_SERVED` and `OVERLAY_TOPICS` this way: the other buckets keep their
   index, and an added bucket is indexed from its own rows alone. Any other change of its settings
   rebuilds it. If the next layer then fails to build, a module whose change
   already ran is built afresh with the previous settings.
3. It is served; an admission that waited at the old layer's door answers
   503 with `Retry-After: 1` and its sender sends it again; the hold ends.

Admissions wait for steps 1 and 2: the restore of the rebuilt modules and the changes applied in place, logged as `held_ms` and exported as `overlay_go_reload_held_seconds`. A module whose settings a reload would refuse to build fails the reload before anything is held: nothing changes.
Lookups go on answering meanwhile. A next layer that does not build (a topic
no module claims, say) is not served: the previous settings are built again
and serve, and the reload answers the error (`overlay_go_reloads_total`
`rolled_back`). Settings other than `OVERLAY_TOPICS`, `OVERLAY_MODULES`, the
modules' own settings, `OVERLAY_ANYTX_KEEP_TOPICS` and the state directories
apply at a restart only; a reload names the ones that changed and leaves them
as they run.

A reload that finds nothing changed builds nothing
(`overlay_go_reloads_total` `unchanged`): the host and its catch-up round run
on. The topics are compared as a set, so their order is no change, and a
module's settings are compared as they are for keeping the module. When the
topics do change, catch-up goes on from where it was: a round in progress
does what it had left plus the topics added. On the topics whose module was
kept, the replay walks keep their cursors and the objects their attempts and
skips; a module built again starts those afresh, so a reload that corrects a
module's settings has its objects tried again.

A line removed from the file is a setting removed, even though the unit's
environment still holds the value it started with. Without
`OVERLAY_ENV_FILE` a reload reads the unchanging environment and changes
nothing.

## Topics on demand

A local application (a storage gateway, a web node) asks the host for a
topic while it uses it, with no change to the env file:

```
POST /admin/topics        (loopback only)
{"id": "site-k", "settings": {"OVERLAY_TOPICS": ["tm_bstore_k", "tm_bstoreblob_k"],
                              "BSTORE_BUCKETS": ["k"], "BSTORE_SERVED": ["k:<owner>:<id>"]},
 "ttl_seconds": 86400}
```

Each item is appended to that setting's comma list for as long as the ask
stands; the answer comes once the [reload](#reload) that serves it is done,
and asks made within a second share one reload. A bridge run with
`-topics-from engine` then announces the topic within its next ask, so the
delivery fabric starts delivering it (within what the host's subscription
allows). Asking again with the
same `id` refreshes `ttl_seconds` and replaces the settings; an ask not
refreshed within its lifetime lapses at the next check (every 30 s), and
`DELETE /admin/topics/{id}` withdraws it at once. `GET /admin/topics` lists
the asks. They are kept in `OVERLAY_TOPICS_DYNAMIC_FILE`, so a restart
carries them.

An ask may append only to the keys `OVERLAY_TOPICS_DYNAMIC_KEYS` names, each
a comma list, so it can never set a path, a port or any single value; every
ask needs `ttl_seconds` (1 s up to the maximum), and the host keeps at most
`OVERLAY_TOPICS_DYNAMIC_MAX`. A body with a field the route does not know is
refused, so a misspelled lifetime never means "forever". An ask is kept only
if the host's settings with it load; if the reload it shares then fails or
rolls back (a topic no module claims), it is dropped (a refresh that fails
withdraws the ask; it never falls back to an earlier version) and answered
with the error, while the host goes on serving what it did. An ask made in
the same second shares that reload and is dropped too: it asks again. A caller
that stops waiting does not change the outcome. Asks the host's bounds no
longer allow when it starts are left out and logged.

## Submit budget

`POST /submit` takes bodies up to 64 MiB, so each remote client has a
budget: a token bucket of requests (`OVERLAY_SUBMIT_PER_SEC`) and one of
body bytes (`OVERLAY_SUBMIT_BYTES_PER_SEC`), each holding a burst of twice
its rate. A request over either answers 429 with `Retry-After` (whole
seconds until it would pass) and is counted in
`overlay_go_submit_limited_total`; it is charged nothing.

- **A client** is the connection's remote address: one IPv4 address, or one
  IPv6 /64. Bridges that reach the host from one IPv4 address (behind one
  NAT) or from one IPv6 /64 are one client and share one budget: size it
  for them together.
- **No proxy awareness.** The host has no trusted proxy setting and reads
  no forwarding header. Behind a reverse proxy on the same host every
  caller is loopback, so the budget is off: budget at the proxy. Behind a
  proxy on another host every caller is the proxy's address and all of
  them share one bucket: size it for the proxy as a whole, or set 0 and
  budget at the proxy.
- **Loopback callers are never budgeted.** They are the host's own bridge
  and applications, which the operator sizes (the bridge's
  `-engine-workers` and `-engine-queue`).
- **Before the body.** A request that declares its length
  (`Content-Length`) is judged by it and refused unread when the bytes left
  do not cover it. A body of undeclared length (chunked) is charged the
  largest body, 64 MiB, before it is read, and given back what it did not
  use when the request ends: bodies in flight can never hold more memory
  than the client's byte budget. A client that sends without a length
  therefore gets few uploads at once (eight at the default); a bridge
  declares its lengths. The byte burst is never less than one 64 MiB body,
  so one such upload at a time always passes, whatever the rate. One that
  cannot reserve answers 429 with `Retry-After: 1`: what is short is held
  by the client's uploads in flight and comes back as they end.
- **Bounded, and a full table refuses nobody.** At most 65,536 clients are
  tracked. Once a second every client whose buckets have refilled (idle
  for two seconds at the defaults) is forgotten, which loses nothing: it
  is then the same as a new one. A new client arriving at a full table
  takes the place of one of the least recently seen. While the table is
  filling (four fifths for IPv6, nine tenths for IPv4) a client not yet
  tracked is tracked by its range, an IPv6 /48 or an IPv4 /24, so a range
  that sprays source addresses shares one budget and cannot push out the
  clients in use, which keep their own. A range tracked this way stays one
  client until its record is forgotten, so it gets no fresh burst when the
  table has room again.

The defaults sit above what one bridge sends: a bridge submits with a few
workers, and the engine admits a few thousand
small objects a second per host. A host fed by a remote bridge at a higher
rate, or a benchmark, raises them or sets 0.

## Host stamps

A host stamp shows, from headers alone, that the engine tied coin to the
chain for a topic it wants delivered (1bsv-ops host-stamps design). The
engine keeps them from a home of its own. With no home nothing changes:
`GET /hostEvidence` answers 404 and the bridge offers no evidence.

Funding is the only thing an operator does, with the engine stopped or
running:

```sh
overlay-engine fund                                          # create the home, print its fund address
overlay-engine fund -wallet json+http://127.0.0.1:3321 -sats 100000
overlay-engine fund -txid <txid>                             # a mined payment to the fund address
```

A sheet is paid from ONE pool coin of at least stamps x sats plus the fee
floor: 32 x 1 + 100 = 132 sat with the defaults
(`OVERLAY_HOSTSTAMP_STAMPS`, `OVERLAY_HOSTSTAMP_SATS`). Coins are not
combined: a pool of many smaller coins mints nothing. `fund` warns when the
amount paid, or a coin imported, is below that minimum, and after any fund
when the pool's largest coin is. `GET /hostEvidence` carries `sheetMinSats`
and `canMint` (the largest pool coin holds it); the engine logs a
`HOST STAMPS` warning naming the settings and `fund` when no coin can mint.

`fund` reads the same settings as the engine (`OVERLAY_ENV_FILE`). The
wallet is a BRC-100 wallet on this machine (loopback only); it pays the
home's fund address, and the payment goes into the home's pool once mined.
With the engine stopped, `fund` puts the payment in the pool itself; start
the engine: it mints a sheet of stamps in the background,
keeps one carrier for each topic it carries (renewed each period, following
reloads and topics on demand), and serves them at `GET /hostEvidence`.

`overlay-engine withdraw -wallet URL [-sats N] [-yes]` pays the largest coin
of the pool back to the wallet as a BRC-29 payment; without `-yes` it only
says what it would pay. With `-yes` it first retires every sheet of stamps
and reclaims what it can into the pool: the unused stamps at once, the used
ones 30 min after the last carrier on the sheet ends (a hop may still hold
a topic by it until then). It reports what came back, a reclaim sent and not
yet mined (it waits `-wait`, default 2m, for each to mine; Ctrl-C ends the wait and the reclaim is taken up by the next run), and each sheet still waiting with the time it frees. Only the
pool is paid out: run `withdraw` again after that time to collect the rest.
The engine mints a new sheet when it starts again.

While the engine runs, it reclaims in the background: a sheet retired by
age, or with every stamp used, comes back the same way, through one reclaim
transaction to the fund address that is sent again until it mines.
`GET /hostEvidence` carries a `reclaim` object (`inFlight`, `inFlightSats`,
`waitingSats`, `nextFree`, `reclaimedSats`, `abandonedSats`), and the gauges
`overlay_go_hoststamp_reclaim_sats{state="inflight|waiting|reclaimed|abandoned"}`
and `overlay_go_hoststamp_reclaims_in_flight` show the same. Abandoned coin
is stamps the network refused to reclaim or found spent elsewhere; each is
logged as a `HOSTSTAMP` warning.
`-redeliver TXID` hands an earlier withdrawal to the wallet again.

While the engine runs it holds the home, and `fund` does not stop it. While
it holds the home the engine keeps `fund.json` there (identity, fund
address, fund script); `fund` refuses one that is not this home's. `fund -txid TXID` then drops the txid in the home's `inbox/`;
`fund -wallet URL -sats N` has the wallet pay the address in `fund.json`
and drops the payment's txid there; `fund` alone prints the identity and
fund address. The running engine reads the inbox at start and every 30 s
and puts each payment in the pool once it has mined and its chain view
shows it. One still not found after 24 h is set aside as
`inbox/<txid>.json.failed` with a `HOST STAMPS` warning: run `fund -txid`
again once it has mined. One already spent is set aside as
`inbox/<txid>.json.spent` with a warning. A payment is put in the pool
once, however often it is dropped: `fund-imported.json` in the home records
every payment and coin put in the pool (seeded from the pool and
`payments/` on first use), and a coin the pool held before or a sheet in
flight holds is never added again. The inbox holds at most 64 payments. A `fund` run with the
engine stopped also puts in the pool any payment left in the inbox.

`withdraw` refuses a running engine: stop it first. `withdraw -yes` also
refuses while a sheet is signed and not settled; start the engine until it
settles. When the network does not confirm it took a withdrawal (a refusal
and a timeout look the same), the coin goes back to the pool and the notice
in `payments/` is kept, marked `"sent": "unknown"`: the payment may still
mine. If it does, hand it to the wallet with `withdraw -redeliver TXID`,
which also puts its change back in the pool; if it does not, nothing was
spent. A withdrawal's change comes back by the withdrawal, so `fund -txid`
of a withdrawal adds nothing. `-redeliver` hands such a withdrawal over only once it has mined,
with its proof, and says so when its coin paid something else.

A home the engine cannot run (a setting above missing or malformed) never
stops the engine: it logs `HOST STAMPS OFF` with the reason, answers 404 at
`GET /hostEvidence`, and `overlay_go_hoststamp_enabled` is 0. Nothing is
minted before the header source has given its tip once; when it fails
later, the last tip it gave is used, and evidence is still presented (a
door judges its age). `overlay_go_hoststamp_tip_age_seconds` is the age of
that tip (0 before the first); past 30 minutes the engine warns, at most
once a minute, `HOST STAMPS: no tip from the header source for ...`: sheets
are rotated by age late.

## Responses

| Route | Status | When |
| --- | --- | --- |
| `POST /submit` | 200 | The bare STEAK map, `{topic: {outputsToAdmit, coinsToRetain, coinsRemoved?}}`; a duplicate answers empty arrays for the topic, as the TypeScript host does |
| | 400 | Bad `x-topics`, a topic not carried, empty body, unparsable BEEF, SPV or fee refusal, or a topic manager's refusal (an error that implements `pkg/module` `Refusal`) |
| | 500 | Any other failure of the engine or a topic manager: a fault of this host, not a verdict on the object |
| | 413 | Body over 64 MiB; one that declares it (`Content-Length`) is refused unread |
| | 429 + `Retry-After` | The client is over its [submit budget](#submit-budget); refused before the body is read. Send it again after `Retry-After` seconds. |
| | 503 + `Retry-After` | SPV reached no verdict (tracker down, header not yet received, deadline), storage did not settle in time, or a topic manager cannot take the object yet (an error that implements `pkg/module` `Deferral`). Not a verdict on the object: send it again. |
| | 500 | Anything else from the engine or storage |
| `POST /lookup` | 200 | `{type: "output-list", outputs: [{beef: [bytes], outputIndex}]}` (BEEF as a JSON byte array, as the TypeScript engine sends it) or `{type: "freeform", result}` |
| | 400 / 413 | Malformed question, unknown service, lookup error / question over 64 KiB |
| | 500 | The lookup service panicked (recovered; [metrics.md](metrics.md), "Panics") |
| any route | 500 | `{"error":"internal error"}`: the route panicked. The host recovered it, logged it with its stack and counted it; the next request is served. |
| `GET /listTopicManagers` | 200 | The carried topic managers, `{topic: {name, shortDescription, iconURL, version, informationURL}}`, as overlay-express answers; with an `ETag`, and 304 to a matching `If-None-Match` |
| `GET /hostEvidence` | 200 | The engine's [host evidence](#host-stamps): `{"sheets": [hex], "topics": {topic: hex carrier}}`, read by the overlay bridge beside it |
| | 404 | No host stamp home: the engine offers no evidence |
| `GET /admin/topics` | 200 | From loopback: `{entries, file}`, the asks [on demand](#topics-on-demand) |
| `POST /admin/topics` | 200 | From loopback: `{id, settings, ttl_seconds}`; answers `{entry, reload}` once the reload is done; 400 for a setting an ask may not set |
| `DELETE /admin/topics/{id}` | 200 | From loopback: `{removed, reload}` |
| `POST /admin/reload` | 200 | From loopback: `{changed, added, removed, modules, rebuilt, in_place, restart, held_ms}`; 409 with `{error, result}` when the settings do not load or the next layer did not build (`result.rolled_back`) |
| `POST /admin/checkpoint` | 200 | `{"name": "<one path component>", "blobs": true}` from loopback (`blobs` defaults to true): the manifest with its `dir`, written under `OVERLAY_STORE_BACKUP_DIR` (`pause_ms`: admissions held) |
| | 403 / 400 / 500 | Not loopback / no name or a malformed body / the checkpoint failed (a name that is not one path component included) |
| `POST /admin/gc` | 200 | `{"dry_run": bool, "rowless": bool}` from loopback: what `store gc` found and removed, per class |
| `POST /admin/prune` | 200 | `{"dry_run": bool, "keep_hours": n}` from loopback: a pass of the anytx retention now (`keep_hours` above 0 replaces the configured keep for this pass) |
| | 400 | The retention is off (no topic, or `OVERLAY_ANYTX_KEEP_HOURS` 0), or a bad `keep_hours` |
| `GET /admin/stats` | 200 | From loopback: the store's counts per topic, transactions, blobs held, applied records; `?files=1` walks the blob files too |
| `/admin/gc`, `/admin/prune`, `/admin/stats` | 403 / 409 / 500 | Not loopback / a maintenance pass (block retention, the anytx retention, gc) is running: ask again when it ends (gc and prune; stats never waits on one) / it failed (`{"error", "result"}`: what it did before the error) |
| `POST /requestSyncResponse` | 200 | GASP list ([catch-up.md](catch-up.md)): header `x-bsv-topic`, body `{version, since, limit}` (limit 0 or over 10000 is 10000); answers `{UTXOList: [{txid, outputIndex, score}], since}`, the topic's unspent outputs with `score >= since`, in score order |
| `POST /requestForeignGASPNode` | 200 | GASP node: body `{graphID: "<txid>.<vout>", txid, outputIndex, metadata}`, `x-bsv-topic` optional (the TypeScript client sends none: the first topic holding `graphID` answers); answers `{graphID, rawTx, outputIndex, proof?}`, `rawTx` and `proof` (BRC-74) as hex |
| | 400 | Malformed body, a topic not carried, a replay-only topic, an output not held |
| | 403 / 413 / 429 + `Retry-After` / 500 | Caller not in `OVERLAY_GASP_ALLOW` / body over 64 KiB / request budget spent / storage failed |

Differences from the TypeScript host: engine and storage failures are 500 or
503 rather than 400; the GASP routes also answer 403 and 429; the
TypeScript host's `/admin/*` routes are not served (catch-up runs on its own
schedule, so there is no `/admin/startGASPSync`); this host's own `/admin`
routes above answer loopback callers only.

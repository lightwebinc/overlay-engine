# The bridge's SPV marker

The bridge on the same machine (overlay-bridge `-verify enforce`) verifies
every object it delivers with overlay-bridge `pkg/spv`, the verifier this host
runs too, and marks one that passed. Without trust, the host verifies every
object again: the same scripts, the same signatures, twice per object on
every host. With trust on, a marked loopback submission skips its **scripts
only**. Package `internal/bridgetrust`; configuration
`OVERLAY_TRUST_BRIDGE_VERIFY` and `OVERLAY_BRIDGE_MARKER_KEY_FILE`
([configuration.md](configuration.md)). It is the TypeScript host's
`OVERLAY_TRUST_BRIDGE_VERIFY`, path for path (overlay-bridge `docs/spv.md`,
"The trust boundary").

## The marker

`X-Overlay-Bridge-Verified: v1=<hex>`: HMAC-SHA256, under a key the bridge
and the host share through a file only they can read, over the label
`overlay-bridge-verified/v1\0` and the exact body. `POST /submit` honors it
only when **all** of these hold:

1. trust is on and the key loaded (at least 32 bytes, mode 0600: the host
   refuses to start otherwise);
2. the request arrived on a loopback address (127.0.0.0/8, ::1, the
   v4-mapped form);
3. exactly one marker header was sent, and its HMAC over the body the host
   read matches, compared in constant time.

Loopback alone is not enough (anything on the machine reaches loopback); the
key alone is not enough (a key that leaked must not let a remote client skip
verification). The HMAC binds the marker to one body, so a marker seen on the
wire cannot be moved to another object; replaying it re-submits bytes that
already passed. A marker that fails any check is **ignored**, never refused:
the object is verified in full, as with no marker.

## What is skipped, what still runs, and why

| Step | With an accepted marker | Why |
| --- | --- | --- |
| Scripts of every unproven transaction (the interpreter, every signature) | **skipped** | The bridge ran `pkg/spv` over these exact bytes and passed every unproven transaction in the object, not only the subject, so whichever transaction the engine treats as the subject is covered. This is the cost: one signature check per input. |
| BEEF parse | runs | The engine needs the parsed object anyway. |
| Merkle paths, against this host's chain tracker | runs | Cheap (the bridge's header API, cached), and a reorg between the bridge's check and this one must not admit a path the chain no longer commits to. |
| Structure, amounts, finality under `OVERLAY_SPV_FINALITY`, coinbase and confiscation maturity, P2SH outputs | runs | No signatures; microseconds. Maturity depends on the tip, which may have moved. |
| Fee floor | runs | The bridge has no fee policy. |
| Topic managers and lookup services | runs | Application rules (a module's field signatures and key derivations included) are the engine's alone; the bridge never runs them. |

`pkg/spv`'s `Verifier.SkipScripts` is the switch: every check of a full
verification but the interpreter loop.

The bridge's verifier must judge scripts at least as strictly as this host
would: run it with the same network (`-verify-network` = `OVERLAY_CHAIN_NETWORK`),
as the lab roles do.

## Paths that never take it

Only `POST /submit` consults the marker, through the pipeline's
`SubmitBridgeVerified`. Everything else goes through the pipeline's plain
`Submit` and is verified in full:

- GASP catch-up and ordered replay (`internal/catchup`): in-process, no
  request, no marker;
- a client submitting directly (an application's CLI, a load generator):
  not loopback, or no key;
- the bridge's facade submissions (client publications): the bridge never
  marks them;
- an object the bridge could not judge (tracker down, header not yet
  arrived, deadline): the bridge submits it unmarked.

The tests: `internal/bridgetrust` (every check, the bridge's marker vector),
`internal/httpapi` (only an accepted marker takes the bridge-verified path; a
marker from off the machine, over other bytes, sent twice or to a host with
trust off takes the full one), `internal/pipeline` (the bridge-verified path
skips the scripts and nothing else) and `integration/trust_test.go` (the
whole host: a bad signature admitted only under an accepted marker, refused
from 192.0.2.10, under another key, over other bytes, with trust off and by
GASP from a peer; an unproven root refused under an accepted marker).

## Metrics

`overlay_go_bridge_marker_total{result}`: accepted (the scripts were
skipped), disabled (trust off), not_loopback, bad_mac. On a host with trust
on behind a bridge in enforce, `accepted` climbs with the plane's deliveries
and the other three stay at zero. An object verified without its scripts
observes 0 in `overlay_go_object_script_inputs`, and its `scripts` stage is
the structure checks alone.

## Measured

Lane L11, 2026-10-24 (multicast-skills `performance-testing.md`, "secp256k1
and the bridge's marker"). A scratch engine on lab-3 fed through a loopback
hop, the same objects with and without the marker, engine CPU per object:
`simple` (one P2PKH input) 0.665 to 0.455 ms at 1000/s and 0.581 to 0.384 ms
at 2000/s (-32 to -34%; the `scripts` stage 0.21 to 0.02 ms); bstore `put1m`
1.186 to 1.010 ms at 800/s (-15%). On lab-2..4 (overlay-engine v0.10.0 with
trust on behind overlay-bridge v0.8.0), a fabric step-load: the Go engine
1.14 to 1.16 ms per object before, 0.72 to 0.75 after (with the decred
verifier, `OVERLAY_SIG_VERIFIER`), `accepted` climbing on every host with
`bad_mac` and `not_loopback` at zero.

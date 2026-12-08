package module

import bmodule "github.com/lightwebinc/bcommon/module"

// Refusal is an error a topic manager returns to refuse an object: a
// verdict on the object, not a failure of the host (bcommon module
// Refusal). A manager's error that implements it with Refused true is
// answered as a refusal (HTTP 400, result "refused" in
// overlay_go_submits_total), so a publisher can tell "this host will not
// take it" from "this host is broken" (HTTP 500). Any other error a manager
// returns stays a host error, and is counted in
// overlay_go_topic_failures_total.
//
// A refusal must be final given what the topic holds: catch-up (GASP and
// ordered replay) takes it as decided and does not ask again. Something the
// manager may take later is a Deferral.
type Refusal = bmodule.Refusal

// Deferral is an error a topic manager returns for an object it cannot
// take yet and may take later: a parent that has not arrived, a proof the
// host's headers do not reach, a bound that is full for now (bcommon module
// Deferral). With Deferred true it is answered like a host that is not
// ready (HTTP 503 with Retry-After, result "pending"), and catch-up asks
// again, where a refusal is decided once. It is not a failure of the host
// and is not counted in overlay_go_topic_failures_total.
type Deferral = bmodule.Deferral

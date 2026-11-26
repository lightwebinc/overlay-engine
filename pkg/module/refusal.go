package module

// Refusal is an error a topic manager returns to refuse an object: a
// verdict on the object, not a failure of the host. A manager's error that
// implements it with Refused true is answered as a refusal (HTTP 400,
// result "refused" in overlay_go_submits_total), so a publisher can tell
// "this host will not take it" from "this host is broken" (HTTP 500).
// Any other error a manager returns stays a host error, and is counted in
// overlay_go_topic_failures_total.
//
// A refusal must be final given what the topic holds: catch-up (GASP and
// ordered replay) takes it as decided and does not ask again, where a host
// error is retried. Something the manager may take later (a parent not yet
// arrived) is not a refusal.
type Refusal interface {
	error
	Refused() bool
}

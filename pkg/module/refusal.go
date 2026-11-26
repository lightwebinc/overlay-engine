package module

// Refusal is an error a topic manager returns to refuse an object: a
// verdict on the object, not a failure of the host. A manager's error that
// implements it with Refused true is answered as a refusal (HTTP 400,
// result "refused" in overlay_go_submits_total), so a publisher can tell
// "this host will not take it" from "this host is broken" (HTTP 500).
// Any other error a manager returns stays a host error.
type Refusal interface {
	error
	Refused() bool
}

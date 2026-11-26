package catchup

import "strings"

// replayOnly names the applications whose specifications forbid an
// unordered synchronization of unspent outputs for their topics: "A host
// MUST NOT enable an unordered synchronization of unspent outputs for
// tm_<app>_ topics: one carries only unspent outputs, so it never carries a
// chain's spent tokens, and it drops what a topic manager refuses without
// retrying it." Each is a chain of tokens, joined by the application's own
// replay, each token with its parent. The rule follows the topic name,
// whichever module manages the topic: an application not yet ported is
// anytx's on this engine, and its rule holds all the same.
var replayOnly = []struct{ prefix, rule string }{
	{"tm_bsecret_", "bsecret spec section 11.6"},
	{"tm_bstore_", "bstore spec section 12.6"},
	{"tm_bstoreblob_", "bstore spec section 12.6"},
	{"tm_borg_", "borg spec section 11.6"},
	{"tm_bchat_", "bchat spec section 11.6"},
	{"tm_bweb_", "bweb spec section 8"},
	{"tm_bdns_", "bdns spec section 12"},
}

// ReplayOnly reports whether a topic is caught up by its application's own
// replay and never by GASP, and the rule that says so.
func ReplayOnly(topic string) (rule string, ok bool) {
	for _, r := range replayOnly {
		if strings.HasPrefix(topic, r.prefix) {
			return r.rule, true
		}
	}
	return "", false
}

// Topics splits the carried topics into those GASP carries, in their order,
// and those it never touches, with the rule for each.
func Topics(carried []string) (gasp []string, replay map[string]string) {
	replay = map[string]string{}
	for _, t := range carried {
		if rule, ok := ReplayOnly(t); ok {
			replay[t] = rule
			continue
		}
		gasp = append(gasp, t)
	}
	return gasp, replay
}

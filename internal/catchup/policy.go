package catchup

import bmodule "github.com/lightwebinc/bcommon/module"

// The applications whose specifications forbid an unordered synchronization
// of unspent outputs for their topics are bcommon's table
// (module.ReplayOnly), the one every host reads: each is a chain of tokens,
// joined by the application's own replay, each token with its parent. The
// rule follows the topic name, whichever module manages the topic: a topic
// of one of these families that anytx manages keeps its rule all the same.

// Topics splits the carried topics into those GASP carries, in their order,
// and those it never touches, with the rule for each.
func Topics(carried []string) (gasp []string, replay map[string]string) {
	replay = map[string]string{}
	for _, t := range carried {
		if rule, ok := bmodule.ReplayOnly(t); ok {
			replay[t] = rule
			continue
		}
		gasp = append(gasp, t)
	}
	return gasp, replay
}

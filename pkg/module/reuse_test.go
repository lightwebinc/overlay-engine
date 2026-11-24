package module

import (
	"testing"

	bmodule "github.com/lightwebinc/bcommon/module"
)

func TestReusable(t *testing.T) {
	inst := &Instance{
		Module: Module{Topics: map[string]bmodule.TopicManager{"tm_bstore_a": nil, "tm_bstoreblob_a": nil, "tm_finger": nil}},
		Reads:  map[string]string{"OVERLAY_TOPICS": "tm_x,tm_bstore_a,tm_bstoreblob_a,tm_finger", "BSTORE_BUCKETS": "a"},
	}
	env := map[string]string{"OVERLAY_TOPICS": "tm_x,tm_y,tm_bstore_a,tm_bstoreblob_a,tm_finger", "BSTORE_BUCKETS": "a"}
	get := func(k string) string { return env[k] }
	if !inst.Reusable(get, true) {
		t.Fatal("a topic of another family rebuilt the module")
	}
	env["OVERLAY_TOPICS"] += ",tm_bstore_b"
	if inst.Reusable(get, true) {
		t.Fatal("a topic of the module's family kept it")
	}
	env["OVERLAY_TOPICS"] = "tm_bstore_a,tm_bstoreblob_a,tm_finger,tm_fingerprint"
	if !inst.Reusable(get, true) {
		t.Fatal("tm_fingerprint is not tm_finger's")
	}
	env["BSTORE_BUCKETS"] = "a,b"
	if inst.Reusable(get, true) {
		t.Fatal("a changed setting kept the module")
	}
	// bstore with a bucket's records topic only: the bucket's blob topic,
	// arriving later, is its (it mounts a blob manager for it).
	recs := &Instance{
		Module: Module{Topics: map[string]bmodule.TopicManager{"tm_bstore_k": nil}},
		Reads:  map[string]string{"OVERLAY_TOPICS": "tm_a,tm_bstore_k"},
	}
	if recs.Reusable(func(string) string { return "tm_a,tm_bstore_k,tm_bstoreblob_k" }, true) {
		t.Fatal("a bucket's blob topic arriving later kept bstore")
	}
	if !recs.Reusable(func(string) string { return "tm_a,tm_b,tm_bstore_k" }, true) {
		t.Fatal("another family's topic rebuilt bstore")
	}
	// An unconfigured bucket's blob topic rebuilds bstore, so the build
	// refuses it as a restart would.
	if recs.Reusable(func(string) string { return "tm_a,tm_bstore_k,tm_bstoreblob_z" }, true) {
		t.Fatal("an unconfigured bucket's blob topic kept bstore")
	}
	// A module that read the host's list follows any change of it.
	follows := &Instance{UsedTopics: true, Reads: map[string]string{}}
	if follows.Reusable(get, true) || !follows.Reusable(get, false) {
		t.Fatal("UsedTopics")
	}
	// A module that claims nothing is compared over the whole list.
	none := &Instance{Reads: map[string]string{"OVERLAY_TOPICS": "tm_x"}}
	if none.Reusable(func(string) string { return "tm_x,tm_y" }, true) {
		t.Fatal("a module with no claims ignored a list change")
	}
}

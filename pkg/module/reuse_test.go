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

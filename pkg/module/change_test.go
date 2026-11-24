package module

import (
	"context"
	"errors"
	"testing"

	bmodule "github.com/lightwebinc/bcommon/module"
)

type testChange struct {
	mod    Module
	topics []string
}

func (c testChange) Module() Module   { return c.mod }
func (c testChange) Topics() []string { return c.topics }
func (c testChange) Apply(context.Context, []bmodule.Output, bmodule.RestoreStorage) (int, error) {
	return 0, nil
}

func mgrs(ts ...string) map[string]bmodule.TopicManager {
	out := map[string]bmodule.TopicManager{}
	for _, t := range ts {
		out[t] = struct{ bmodule.TopicManager }{}
	}
	return out
}

func TestChanged(t *testing.T) {
	var topics []string
	var refuse bool
	inst := &Instance{
		Name:   "m",
		Module: Module{Topics: mgrs("tm_m_a")},
		Reads:  map[string]string{"OVERLAY_TOPICS": "tm_x,tm_m_a", "M_ITEMS": "a", "M_OTHER": "1"},
		changes: changes{keys: []string{"M_ITEMS", "OVERLAY_TOPICS"}, fn: func(get func(string) string) (Change, error) {
			if refuse {
				return nil, errors.New("refused")
			}
			_ = get("M_ITEMS")
			return testChange{mod: Module{Topics: mgrs("tm_m_a", "tm_m_b")}, topics: topics}, nil
		}},
	}
	env := map[string]string{"OVERLAY_TOPICS": "tm_x,tm_m_a,tm_m_b", "M_ITEMS": "a,b", "M_OTHER": "1"}
	get := func(k string) string { return env[k] }

	topics = []string{"tm_m_b"}
	nx, err := inst.Changed(get, true)
	if err != nil || nx == nil || nx.pending == nil || nx.BG != inst.BG || nx.Fresh {
		t.Fatalf("a change in the keys: %+v %v", nx, err)
	}
	if nx.Reads["M_ITEMS"] != "a,b" || nx.Reads["M_OTHER"] != "1" {
		t.Fatalf("reads %v", nx.Reads)
	}
	if inst.Module.Topics["tm_m_b"] != nil || inst.pending != nil {
		t.Fatal("the running instance was changed")
	}

	// A topic the module manages already, or one its next module does not
	// manage, is never handed to it: built afresh.
	for _, bad := range [][]string{{"tm_m_a"}, {"tm_m_c"}} {
		topics = bad
		if nx, err := inst.Changed(get, true); err != nil || nx != nil {
			t.Fatalf("Topics %v: %+v %v", bad, nx, err)
		}
	}
	topics = []string{"tm_m_b"}

	// A setting outside the keys: built afresh.
	env["M_OTHER"] = "2"
	if nx, err := inst.Changed(get, true); err != nil || nx != nil {
		t.Fatalf("another setting: %+v %v", nx, err)
	}
	env["M_OTHER"] = "1"

	// OVERLAY_TOPICS outside the keys compares over the module's family, as
	// Reusable does: another module's topic does not stop a change in place.
	inst.changes.keys = []string{"M_ITEMS"}
	env["OVERLAY_TOPICS"] = "tm_x,tm_y,tm_m_a"
	if nx, err := inst.Changed(get, true); err != nil || nx == nil {
		t.Fatalf("another module's topic: %+v %v", nx, err)
	}
	env["OVERLAY_TOPICS"] = "tm_x,tm_m_a,tm_m_b"
	if nx, err := inst.Changed(get, true); err != nil || nx != nil {
		t.Fatalf("the module's own topic outside its keys: %+v %v", nx, err)
	}
	inst.changes.keys = []string{"M_ITEMS", "OVERLAY_TOPICS"}

	// A module that follows the host's list is built afresh when it changes.
	inst.UsedTopics = true
	if nx, err := inst.Changed(get, true); err != nil || nx != nil {
		t.Fatalf("UsedTopics: %+v %v", nx, err)
	}
	inst.UsedTopics = false

	// Settings the module refuses are an error.
	refuse = true
	if _, err := inst.Changed(get, true); err == nil {
		t.Fatal("refused settings")
	}
}

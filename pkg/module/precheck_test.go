package module

import (
	"context"
	"testing"

	bmodule "github.com/lightwebinc/bcommon/module"
)

// precheckManager is a stub manager that is a Prechecker.
type precheckManager struct{ stubManager }

func (precheckManager) Precheck(ctx context.Context) context.Context { return ctx }

func init() {
	Register("t-precheck", func(Host) (Module, error) {
		return Module{Topics: map[string]bmodule.TopicManager{"tm_a": precheckManager{}}}, nil
	})
}

func TestMountCollectsPrechecks(t *testing.T) {
	m, err := Mount([]string{"t-precheck", "t-two"}, Host{Topics: []string{"tm_a", "tm_b"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Prechecks["tm_a"].(precheckManager); !ok || len(m.Prechecks) != 1 {
		t.Fatalf("prechecks %v", m.Prechecks)
	}
}

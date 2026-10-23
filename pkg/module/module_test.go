package module

import (
	"strings"
	"testing"

	bmodule "github.com/lightwebinc/bcommon/module"
)

func reg(name string, topics, lookups []string) {
	Register(name, func(Host) (Module, error) {
		m := Module{Topics: map[string]bmodule.TopicManager{}, Lookups: map[string]bmodule.LookupService{}}
		for _, t := range topics {
			m.Topics[t] = stubManager{}
		}
		for _, l := range lookups {
			m.Lookups[l] = &stubLookup{}
		}
		return m, nil
	})
}

func init() {
	reg("t-one", []string{"tm_a"}, []string{"ls_a"})
	reg("t-two", []string{"tm_b"}, []string{"ls_b"})
	reg("t-clash-topic", []string{"tm_a"}, nil)
	reg("t-clash-ls", nil, []string{"ls_a"})
	reg("t-foreign", []string{"tm_z"}, nil)
}

func TestMount(t *testing.T) {
	h := Host{Topics: []string{"tm_a", "tm_b"}}
	m, err := Mount([]string{"t-one", "t-two"}, h, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.Owner["tm_a"] != "t-one" || m.Owner["ls_b"] != "t-two" || len(m.TopicManagers) != 2 {
		t.Fatalf("%+v", m.Owner)
	}
	for names, want := range map[string]string{
		"t-one":                  "no mounted module manages",
		"t-one,t-clash-topic":    "claimed by both",
		"t-one,t-two,t-clash-ls": "claimed by both",
		"t-foreign":              "does not carry",
		"nope":                   "not compiled",
	} {
		_, err := Mount(strings.Split(names, ","), h, nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", names, err, want)
		}
	}
}

func TestRegisterTwicePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	reg("t-one", nil, nil)
}

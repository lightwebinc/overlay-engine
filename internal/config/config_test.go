package config

import (
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func base() map[string]string {
	return map[string]string{
		"OVERLAY_TOPICS":            "tm_a, tm_b",
		"OVERLAY_MONGO_URI":         "mongodb://127.0.0.1:27018/?replicaSet=rs0",
		"OVERLAY_CHAIN_TRACKER_URL": "http://127.0.0.1:9178",
		"OVERLAY_NODE_ID":           "node-a",
	}
}

func TestDefaults(t *testing.T) {
	c, err := load(env(base()))
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 8280 || c.Listen != "0.0.0.0" || c.MongoDatabase != "overlay" {
		t.Fatalf("defaults: %+v", c)
	}
	if strings.Join(c.Topics, ",") != "tm_a,tm_b" || strings.Join(c.Modules, ",") != "anytx" {
		t.Fatalf("lists: %v %v", c.Topics, c.Modules)
	}
	if c.Network != spv.NetworkMain || c.GenesisHash != GenesisMain || c.Finality != spv.FinalityIgnore {
		t.Fatalf("chain: %s %s %s", c.Network, c.GenesisHash, c.Finality)
	}
	if c.VerifyTimeout != 5*time.Second || c.ReconcileDepth != 10 || c.ReconcileEvery != 30*time.Second || c.MinFeeSatPerKB != 0 {
		t.Fatalf("numbers: %+v", c)
	}
}

func TestRefusals(t *testing.T) {
	cases := map[string]map[string]string{
		"no topics":       {"OVERLAY_TOPICS": ""},
		"empty topic":     {"OVERLAY_TOPICS": "tm_a,,tm_b"},
		"repeated topic":  {"OVERLAY_TOPICS": "tm_a,tm_a"},
		"no mongo":        {"OVERLAY_MONGO_URI": ""},
		"bad tracker":     {"OVERLAY_CHAIN_TRACKER_URL": "woc:main"},
		"bad port":        {"OVERLAY_PORT": "99999"},
		"bad network":     {"OVERLAY_CHAIN_NETWORK": "regtest"},
		"all, no genesis": {"OVERLAY_CHAIN_NETWORK": "all"},
		"bad genesis":     {"OVERLAY_GENESIS_HASH": "xyz"},
		"bad finality":    {"OVERLAY_SPV_FINALITY": "maybe"},
		"bad depth":       {"OVERLAY_RECONCILE_DEPTH": "-1"},
	}
	for name, over := range cases {
		m := base()
		for k, v := range over {
			m[k] = v
		}
		if _, err := load(env(m)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLabChain(t *testing.T) {
	m := base()
	m["OVERLAY_CHAIN_NETWORK"] = "all"
	m["OVERLAY_GENESIS_HASH"] = strings.ToUpper(GenesisTest)
	c, err := load(env(m))
	if err != nil {
		t.Fatal(err)
	}
	if c.Network != spv.NetworkAll || c.GenesisHash != GenesisTest {
		t.Fatalf("%s %s", c.Network, c.GenesisHash)
	}
}

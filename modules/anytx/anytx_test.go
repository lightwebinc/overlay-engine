package anytx

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

func TestAdmitsEveryOutput(t *testing.T) {
	f := testutil.NewFixture(t, 9)
	tx := f.Spend(t, 0)
	beef, subject, txid, err := transaction.ParseBeef(testutil.BEEF(t, tx))
	if err != nil || subject == nil {
		t.Fatal(err)
	}
	ai, err := Manager{Topic: "tm_a"}.IdentifyAdmissibleOutputs(t.Context(), beef, txid, nil)
	if err != nil || len(ai.OutputsToAdmit) != 2 || ai.CoinsToRetain == nil {
		t.Fatalf("%+v %v", ai, err)
	}
	other := chainhash.Hash{9, 9}
	ai, _ = Manager{}.IdentifyAdmissibleOutputs(t.Context(), beef, &other, nil)
	if len(ai.OutputsToAdmit) != 0 {
		t.Fatal("a txid outside the object admitted outputs")
	}
}

func TestParseOutpoint(t *testing.T) {
	id := "0000000000000000000000000000000000000000000000000000000000000001"
	if op, err := parseOutpoint(id + ".7"); err != nil || op.Index != 7 {
		t.Fatal(op, err)
	}
	for _, bad := range []string{id, id + ".", id + ".07", id + ".-1", "ab.1", id + "0.1"} {
		if _, err := parseOutpoint(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestTopicsOverride(t *testing.T) {
	t.Setenv("OVERLAY_ANYTX_TOPICS", "tm_b")
	m, err := New(module.Host{Topics: []string{"tm_a", "tm_b"}})
	if err != nil || len(m.TopicManagers) != 1 || m.TopicManagers["tm_b"] == nil {
		t.Fatalf("%v %v", m.TopicManagers, err)
	}
}

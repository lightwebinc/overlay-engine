package module

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
)

// topicsLookup is a Restorer that records the topics of the rows it is
// handed, and how many rows.
type topicsLookup struct {
	stubLookup
	mu     sync.Mutex
	topics []string
	rows   int
}

func (l *topicsLookup) Restore(_ context.Context, outs []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, o := range outs {
		if !slices.Contains(l.topics, o.Topic) {
			l.topics = append(l.topics, o.Topic)
		}
	}
	l.rows = len(outs)
	return len(outs), nil
}

// pagedStorage answers FindUTXOsForTopic with n rows per topic, in pages,
// and counts the reads per topic. Nothing else is called by Restore.
type pagedStorage struct {
	engine.Storage
	n     map[string]int
	reads map[string]int
}

func (s *pagedStorage) FindUTXOsForTopic(_ context.Context, topic string, since float64, limit uint32, _ bool) ([]*engine.Output, error) {
	s.reads[topic]++
	var out []*engine.Output
	for i := 1; i <= s.n[topic] && uint32(len(out)) < limit; i++ { //nolint:gosec // small
		score := float64(i)
		if score < since {
			continue
		}
		var h chainhash.Hash
		copy(h[:], topic)
		h[31] = byte(i)
		h[30] = byte(i >> 8)
		out = append(out, &engine.Output{Outpoint: transaction.Outpoint{Txid: h}, Topic: topic, Score: score})
	}
	return out, nil
}

var (
	restoreX = &topicsLookup{}
	restoreY = &topicsLookup{}
)

func init() {
	Register("t-restore-x", func(Host) (Module, error) {
		return Module{Topics: map[string]bmodule.TopicManager{"tm_x1": stubManager{}, "tm_x2": stubManager{}},
			Lookups: map[string]bmodule.LookupService{"ls_x": restoreX}}, nil
	})
	Register("t-restore-y", func(Host) (Module, error) {
		return Module{Topics: map[string]bmodule.TopicManager{"tm_y": stubManager{}},
			Lookups: map[string]bmodule.LookupService{"ls_y": restoreY}}, nil
	})
	Register("t-restore-plain", func(Host) (Module, error) {
		return Module{Topics: map[string]bmodule.TopicManager{"tm_load": stubManager{}}}, nil
	})
}

// TestRestoreOwnTopics: each restorer is handed its own module's topics'
// rows only, every page of them once; a topic no restorer reads (a load
// topic of a module without one) is never read.
func TestRestoreOwnTopics(t *testing.T) {
	carried := []string{"tm_load", "tm_x1", "tm_y", "tm_x2"}
	m, err := Mount([]string{"t-restore-x", "t-restore-y", "t-restore-plain"}, Host{Topics: carried}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.RestoreTopics["ls_x"], []string{"tm_x1", "tm_x2"}) || !slices.Equal(m.RestoreTopics["ls_y"], []string{"tm_y"}) {
		t.Fatalf("restore topics %v", m.RestoreTopics)
	}
	st := &pagedStorage{n: map[string]int{"tm_load": 5000, "tm_x1": 2500, "tm_x2": 3, "tm_y": 1000}, reads: map[string]int{}}
	counts, err := m.Restore(t.Context(), Host{Topics: carried, Storage: st})
	if err != nil {
		t.Fatal(err)
	}
	if counts["ls_x"] != 2503 || counts["ls_y"] != 1000 {
		t.Fatalf("counts %v (every row once, the page edges included)", counts)
	}
	if !slices.Equal(restoreX.topics, []string{"tm_x1", "tm_x2"}) || !slices.Equal(restoreY.topics, []string{"tm_y"}) {
		t.Fatalf("handed %v and %v", restoreX.topics, restoreY.topics)
	}
	if st.reads["tm_load"] != 0 {
		t.Fatalf("a topic no restorer reads was read %d times", st.reads["tm_load"])
	}
	if st.reads["tm_x1"] != 3 || st.reads["tm_y"] != 2 {
		t.Fatalf("pages read %v", st.reads)
	}
}

package main

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/bdns/zonerec"
	"github.com/lightwebinc/bweb/siterec"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// TestEveryModuleMountsTogether builds every module this binary carries on
// one host, with the least each needs, and merges them: the composition a
// host that runs the whole stack has. It is what catches two modules that
// claim one topic or one lookup name, two that register one metric, and a
// module whose pinned release no longer builds beside the others.
//
// The list is module.Registered, so a module added to the binary is in this
// test from that commit: if it needs a setting to mount, the test says
// which, and the setting is added to the table below.
func TestEveryModuleMountsTogether(t *testing.T) {
	headers := httptest.NewServer(http.NotFoundHandler())
	defer headers.Close()
	dir := t.TempDir()
	const (
		site = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
		zone = "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100"
	)
	var siteID, zoneID [32]byte
	if _, err := hex.Decode(siteID[:], []byte(site)); err != nil {
		t.Fatal(err)
	}
	if _, err := hex.Decode(zoneID[:], []byte(zone)); err != nil {
		t.Fatal(err)
	}
	// The least each module needs, and the topics it then manages.
	type need struct {
		env    map[string]string
		topics []string
		lookup string
	}
	needs := map[string]need{
		"anytx": {
			env:    map[string]string{"OVERLAY_ANYTX_TOPICS": "tm_anytx_demo"},
			topics: []string{"tm_anytx_demo"}, lookup: "ls_anytx",
		},
		"bbox": {
			env:    map[string]string{"BBOX_OFFICES": "support_qzxkvbmwtr", "BBOX_STATE_DIR": filepath.Join(dir, "bbox")},
			topics: []string{"tm_bbox_support_qzxkvbmwtr"}, lookup: "ls_bbox",
		},
		"bdns": {
			env:    map[string]string{"BDNS_ZONES": zone, "BDNS_HEADERS_URL": headers.URL},
			topics: []string{zonerec.Topic(zoneID)}, lookup: "ls_bdns",
		},
		"blogs": {
			env:    map[string]string{"BLOGS_STREAMS": "example_app_qzxkvbmwtr=open"},
			topics: []string{"tm_log_example_app_qzxkvbmwtr"}, lookup: "ls_log",
		},
		"borg": {
			env:    map[string]string{"BORG_HALLS": "example_qzxkvbmwtr", "BORG_STATE_DIR": filepath.Join(dir, "borg"), "BORG_HEADERS_URL": headers.URL},
			topics: []string{"tm_borg_example_qzxkvbmwtr"}, lookup: "ls_borg",
		},
		"bsecret": {
			env:    map[string]string{"BSECRET_CRYPTS": "example_hmqzvtkwrx", "BSECRET_STATE_DIR": filepath.Join(dir, "bsecret"), "BSECRET_HEADERS_URL": headers.URL},
			topics: []string{"tm_bsecret_example_hmqzvtkwrx"}, lookup: "ls_bsecret",
		},
		"bstore": {
			env:    map[string]string{"BSTORE_BUCKETS": "photos_hmqzvtkwrx", "BSTORE_STATE_DIR": filepath.Join(dir, "bstore"), "BSTORE_HEADERS_URL": headers.URL},
			topics: []string{"tm_bstore_photos_hmqzvtkwrx"}, lookup: "ls_bstore",
		},
		"bweb": {
			env:    map[string]string{"BWEB_SITES": site, "BWEB_HEADERS_URL": headers.URL},
			topics: []string{siterec.Topic(siteID)}, lookup: "ls_bweb",
		},
		"finger": {
			topics: []string{"tm_finger"}, lookup: "ls_finger",
		},
	}

	names := module.Registered()
	env := map[string]string{}
	var topics []string
	for _, name := range names {
		n, ok := needs[name]
		if !ok {
			t.Fatalf("module %q is in the binary and not in this test: add what it needs to mount", name)
		}
		for k, v := range n.env {
			env[k] = v
		}
		topics = append(topics, n.topics...)
	}
	sort.Strings(topics)
	env["OVERLAY_TOPICS"] = strings.Join(topics, ",")

	bg := module.NewBackground()
	defer bg.Stop(10 * time.Second)
	h := module.Host{
		Topics:     topics,
		Registerer: prometheus.NewRegistry(),
		Getenv:     func(k string) string { return env[k] },
		Background: bg,
	}
	m, err := module.Mount(names, h, nil)
	if err != nil {
		t.Fatalf("the modules do not mount together: %v", err)
	}
	defer func() {
		for _, inst := range m.Instances {
			inst.BG.Stop(10 * time.Second)
		}
	}()
	if len(m.Instances) != len(names) {
		t.Fatalf("%d modules mounted, %d are in the binary", len(m.Instances), len(names))
	}
	for _, name := range names {
		n := needs[name]
		for _, topic := range n.topics {
			if m.Owner[topic] != name {
				t.Errorf("topic %s is mounted by %q, want %q", topic, m.Owner[topic], name)
			}
			if m.TopicManagers[topic] == nil {
				t.Errorf("topic %s has no manager", topic)
			}
		}
		if m.Owner[n.lookup] != name || m.LookupServices[n.lookup] == nil {
			t.Errorf("lookup service %s is mounted by %q, want %q", n.lookup, m.Owner[n.lookup], name)
		}
	}
	if len(m.TopicManagers) != len(topics) {
		t.Errorf("%d topic managers for %d topics", len(m.TopicManagers), len(topics))
	}
}

package hostevidence

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// The sheet size settings load, and the minimum coin follows them.
func TestSheetSettings(t *testing.T) {
	env := map[string]string{EnvHome: "/h"}
	get := func(k string) string { return env[k] }
	s, err := Load(get)
	if err != nil || s.SheetMinSats() != 32*100+100 {
		t.Fatalf("default: %d %v", s.SheetMinSats(), err)
	}
	env[EnvStamps], env[EnvSats] = "8", "200"
	if s, err = Load(get); err != nil || s.Stamps != 8 || s.Sats != 200 || s.SheetMinSats() != 8*200+100 {
		t.Fatalf("%+v %v", s, err)
	}
	for k, v := range map[string]string{EnvStamps: "0", EnvSats: "0"} {
		bad := map[string]string{EnvHome: "/h", k: v}
		if _, err := Load(func(k string) string { return bad[k] }); err == nil {
			t.Errorf("%s=%s taken", k, v)
		}
	}
	for _, v := range []string{"x", "1024"} {
		bad := map[string]string{EnvHome: "/h", EnvStamps: v}
		if _, err := Load(func(k string) string { return bad[k] }); err == nil {
			t.Errorf("%s=%s taken", EnvStamps, v)
		}
	}
}

// fund warns of a coin too small for a sheet, and of a pool that cannot
// mint one.
func TestFundWarnsSmallCoin(t *testing.T) {
	r := newRig(t)
	get := func(k string) string {
		return map[string]string{EnvHome: r.s.Home, EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}[k]
	}
	var out, errb bytes.Buffer
	Main("fund", []string{"-wallet", "json+http://192.0.2.1:3321", "-sats", "1000"}, get, &out, &errb)
	if !strings.Contains(out.String(), "a sheet needs one coin of at least 3300 sat; this coin cannot mint one, and coins are not combined") {
		t.Fatalf("no coin warning: %s", out.String())
	}
	out.Reset()
	if got := Main("fund", nil, get, &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s", got, errb.String())
	}
	if !strings.Contains(out.String(), "the pool's largest coin is 0 sat") || !strings.Contains(out.String(), EnvStamps) {
		t.Fatalf("no pool warning: %s", out.String())
	}
	// A pool that can mint is not warned of.
	r.funded(t)
	out.Reset()
	Main("fund", nil, get, &out, &errb)
	if strings.Contains(out.String(), "WARNING") {
		t.Fatalf("warned of a pool that can mint: %s", out.String())
	}
}

// /hostEvidence says the minimum and whether the pool can mint.
func TestAnswerCanMint(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, err := Open(r.s, quiet())
	if err != nil || svc == nil {
		t.Fatal(err)
	}
	defer svc.Close()
	a := svc.build()
	raw, _ := json.Marshal(a)
	if !strings.Contains(string(raw), `"sheetMinSats":3300`) || !strings.Contains(string(raw), `"canMint":true`) {
		t.Fatalf("%s", raw)
	}
	svc.minSats = largestPoolCoin(svc.home.e.Pool) + 1
	if a = svc.build(); a.CanMint || a.SheetMinSats != svc.minSats {
		t.Fatalf("%+v", a)
	}
}

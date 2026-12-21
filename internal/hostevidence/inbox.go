package hostevidence

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bcommon/bwallet"
)

// Funding while the engine runs. The engine holds the home, so "fund"
// cannot touch its pool: it drops the payment's txid in the home's inbox
// instead, and the running engine puts it in the pool once the payment has
// mined and its chain view shows it. fund.json tells "fund" where to pay.
const (
	fundInfoFile = "fund.json"
	inboxDir     = "inbox"
	// importedFile records the txids put in the pool, so a payment
	// dropped twice is put in once: Pool.Add drops an outpoint the pool
	// holds, and not one a sheet in flight has taken out of it.
	importedFile = "fund-imported.json"
	// inboxMax bounds the inbox.
	inboxMax = 64
	// inboxEvery is how often the running engine reads the inbox.
	inboxEvery = 30 * time.Second
	// inboxGiveUp is how long a payment is asked for before it is set
	// aside as <txid>.json.failed.
	inboxGiveUp = 24 * time.Hour
	// inboxSayEvery is how often a payment still not found is logged.
	inboxSayEvery = 10 * time.Minute
	// failedSuffix marks an inbox file set aside.
	failedSuffix = ".failed"
)

// fundInfo is fund.json: where "fund" pays while the engine runs.
type fundInfo struct {
	Identity string `json:"identity"`
	Address  string `json:"fund_address"`
	Script   string `json:"fund_script"`
}

// inboxEntry is one payment in the inbox.
type inboxEntry struct {
	Txid string    `json:"txid"`
	At   time.Time `json:"at"`
}

// writeAtomic writes v as JSON to path, mode 0600, through a temporary
// file renamed over it: a reader sees the old file or the new, never half.
func writeAtomic(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*") // mode 0600
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(append(raw, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// writeFundInfo writes the home's fund.json.
func writeFundInfo(home string, e *bwallet.Embedded) error {
	sc, err := e.Signer().FundScript()
	if err != nil {
		return err
	}
	addr, err := e.FundAddress(e.Mainnet)
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(home, fundInfoFile), fundInfo{Identity: e.Signer().IdentityHex(), Address: addr, Script: hex.EncodeToString(sc.Bytes())})
}

// readFundInfo reads the home's fund.json, and checks that its script is a
// P2PKH one paying its address: a payment goes nowhere else.
func readFundInfo(home string, mainnet bool) (*fundInfo, *script.Script, error) {
	raw, err := os.ReadFile(filepath.Join(home, fundInfoFile)) //nolint:gosec // the home
	if err != nil {
		return nil, nil, err
	}
	var fi fundInfo
	if err := json.Unmarshal(raw, &fi); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", fundInfoFile, err)
	}
	sc, err := script.NewFromHex(fi.Script)
	if err != nil || !sc.IsP2PKH() {
		return nil, nil, fmt.Errorf("%s: the fund script is not a P2PKH script", fundInfoFile)
	}
	pkh, err := sc.PublicKeyHash()
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", fundInfoFile, err)
	}
	a, err := script.NewAddressFromPublicKeyHash(pkh, mainnet)
	if err != nil || a.AddressString != fi.Address {
		return nil, nil, fmt.Errorf("%s: the fund script does not pay the fund address %s", fundInfoFile, fi.Address)
	}
	return &fi, sc, nil
}

// validTxid is 64 lowercase hex digits.
func validTxid(s string) bool {
	return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == ""
}

// inboxFiles are the payments waiting in the home's inbox, by txid, sorted,
// at most inboxMax.
func inboxFiles(home string) ([]string, error) {
	ents, err := os.ReadDir(filepath.Join(home, inboxDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		n := e.Name()
		if e.Type().IsRegular() && strings.HasSuffix(n, ".json") && !strings.HasPrefix(n, ".") {
			out = append(out, strings.TrimSuffix(n, ".json"))
		}
	}
	slices.Sort(out)
	if len(out) > inboxMax {
		out = out[:inboxMax]
	}
	return out, nil
}

func inboxPath(home, txid string) string { return filepath.Join(home, inboxDir, txid+".json") }

// dropInbox puts a payment in the home's inbox. A payment already there is
// left as it is.
func dropInbox(home, txid string, now time.Time) (string, error) {
	if !validTxid(txid) {
		return "", usagef("-txid %q is not a transaction id (64 lowercase hex digits)", txid)
	}
	path := inboxPath(home, txid)
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	waiting, err := inboxFiles(home)
	if err != nil {
		return "", err
	}
	if len(waiting) >= inboxMax {
		return "", fmt.Errorf("the host stamp inbox %s holds %d payments already, the most it takes: let the engine put them in the pool first", filepath.Dir(path), inboxMax)
	}
	return path, writeAtomic(path, inboxEntry{Txid: txid, At: now.UTC()})
}

// imported are the txids already put in the pool.
func imported(home string) (map[string]bool, error) {
	raw, err := os.ReadFile(filepath.Join(home, importedFile)) //nolint:gosec // the home
	if errors.Is(err, os.ErrNotExist) {
		return map[string]bool{}, nil
	}
	if err != nil {
		return nil, err
	}
	var st struct {
		Txids []string `json:"txids"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("%s: %w", importedFile, err)
	}
	out := make(map[string]bool, len(st.Txids))
	for _, t := range st.Txids {
		out[t] = true
	}
	return out, nil
}

// addPayment puts an imported payment in the pool once. A payment put in
// before is not added again (already): its coin may be in a sheet in
// flight, out of the pool and not yet spent on chain. Only the holder of
// the home calls it.
func addPayment(home string, pool *bwallet.Pool, im *bwallet.Import) (added int, already bool, err error) {
	done, err := imported(home)
	if err != nil {
		return 0, false, err
	}
	if done[im.Txid] {
		return 0, true, nil
	}
	if added, err = pool.Add(im.Outputs...); err != nil {
		return 0, false, err
	}
	done[im.Txid] = true
	txids := make([]string, 0, len(done))
	for t := range done {
		txids = append(txids, t)
	}
	slices.Sort(txids)
	return added, false, writeAtomic(filepath.Join(home, importedFile), struct {
		Txids []string `json:"txids"`
	}{txids})
}

// inbox puts the payments in the home's inbox in its pool. It is used by
// the holder of the home only, from one goroutine.
type inbox struct {
	home string
	pool *bwallet.Pool
	// imp reads a mined payment to the fund script by txid
	// (bwallet.ImportTxid).
	imp        func(ctx context.Context, txid string) (*bwallet.Import, error)
	now        func() time.Time
	info, warn func(msg string, args ...any)
	// said is when a payment not found yet was last logged.
	said map[string]time.Time
}

// drain makes one pass over the inbox.
func (b *inbox) drain(ctx context.Context) {
	txids, err := inboxFiles(b.home)
	if err != nil {
		b.warn("HOST STAMPS: the fund inbox cannot be read", "err", err.Error())
		return
	}
	if b.said == nil {
		b.said = map[string]time.Time{}
	}
	for _, txid := range txids {
		if ctx.Err() != nil {
			return
		}
		b.one(ctx, txid)
	}
}

func (b *inbox) setAside(txid, why string, args ...any) {
	path := inboxPath(b.home, txid)
	delete(b.said, txid)
	if err := os.Rename(path, path+failedSuffix); err != nil {
		b.warn("HOST STAMPS: a fund inbox file cannot be set aside", "file", path, "err", err.Error())
		return
	}
	b.warn("HOST STAMPS: a payment in the fund inbox is set aside: "+why, append([]any{"txid", txid, "file", path + failedSuffix}, args...)...)
}

func (b *inbox) one(ctx context.Context, txid string) {
	path := inboxPath(b.home, txid)
	var e inboxEntry
	raw, err := os.ReadFile(path) //nolint:gosec // the home
	if err == nil {
		err = json.Unmarshal(raw, &e)
	}
	if err != nil || !validTxid(txid) || e.Txid != txid {
		b.setAside(txid, "it is not a payment this engine wrote")
		return
	}
	done, err := imported(b.home)
	if err != nil {
		b.warn("HOST STAMPS: the record of payments imported cannot be read", "err", err.Error())
		return
	}
	if done[txid] {
		_ = os.Remove(path)
		delete(b.said, txid)
		b.info("host stamps: a payment in the fund inbox is in the pool already", "txid", txid)
		return
	}
	ictx, cancel := context.WithTimeout(ctx, time.Minute)
	im, err := b.imp(ictx, txid)
	cancel()
	if errors.Is(err, bwallet.ErrSpent) {
		// Only this home can spend its fund script: it was in the pool
		// before, and is spent.
		_ = os.Remove(path)
		delete(b.said, txid)
		b.info("host stamps: a payment in the fund inbox is spent already; it was in the pool before", "txid", txid)
		return
	}
	now := b.now()
	if err != nil {
		if age := now.Sub(e.At); age >= inboxGiveUp {
			b.setAside(txid, "not found mined in its chain view for "+age.Round(time.Minute).String()+"; fund -txid it again once it has mined", "err", err.Error())
			return
		}
		if last, ok := b.said[txid]; !ok || now.Sub(last) >= inboxSayEvery {
			b.said[txid] = now
			b.info("host stamps: a payment in the fund inbox is not in the pool yet; asking again", "txid", txid, "err", err.Error())
		}
		return
	}
	added, already, err := addPayment(b.home, b.pool, im)
	if err != nil {
		b.warn("HOST STAMPS: a payment in the fund inbox cannot be put in the pool", "txid", txid, "err", err.Error())
		return
	}
	_ = os.Remove(path)
	delete(b.said, txid)
	if already {
		b.info("host stamps: a payment in the fund inbox is in the pool already", "txid", txid)
		return
	}
	b.info("host stamps: funded from the inbox", "txid", txid, "sats", im.Sats, "outputs", added, "height", im.Height,
		"pool_sats", b.pool.Balance(), "pool_coins", b.pool.Count())
}

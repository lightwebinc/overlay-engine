package hostevidence

import (
	"bytes"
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
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
)

// Funding while the engine runs. The engine holds the home, so "fund"
// cannot touch its pool: it drops the payment's txid in the home's inbox
// instead, and the running engine puts it in the pool once the payment has
// mined and its chain view shows it. fund.json tells "fund" where to pay.
const (
	fundInfoFile = "fund.json"
	inboxDir     = "inbox"
	// importedFile records the payments and coins put in the pool, so a
	// payment is put in once: Pool.Add drops an outpoint the pool holds,
	// and not one a sheet in flight has taken out of it.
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
	// spentSuffix marks an inbox file whose payment is spent already.
	spentSuffix = ".spent"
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

// ErrImportRefused is a payment whose coin may already be the pool's: an
// output was in the pool before, or a sheet in flight holds it. Adding it
// again could count a coin hoststamp has spent.
var ErrImportRefused = errors.New("not put in the pool")

// importRecord is fund-imported.json: what fund and the inbox have put in
// the pool. Seeded, on first load, with every coin in the pool then and
// every withdrawal in payments/, so coin that came in another way is known.
type importRecord struct {
	Seeded    bool     `json:"seeded"`
	Txids     []string `json:"txids"`
	Outpoints []string `json:"outpoints"`
	// Pending is an import begun and not finished: written before
	// Pool.Add, cleared after. reconcile settles one a crash left.
	Pending []pendingImport `json:"pending,omitempty"`

	txids, outpoints map[string]bool
	// skipped are notices in payments/ seeding could not read.
	skipped []string
}

type pendingImport struct {
	Txid    string           `json:"txid"`
	Outputs []bwallet.Output `json:"outputs"`
}

func (r *importRecord) index() {
	r.txids, r.outpoints = map[string]bool{}, map[string]bool{}
	for _, t := range r.Txids {
		r.txids[t] = true
	}
	for _, o := range r.Outpoints {
		r.outpoints[o] = true
	}
}

// held is whether an outpoint was put in the pool before, or an import
// not finished holds it.
func (r *importRecord) held(k string) bool {
	if r.outpoints[k] {
		return true
	}
	for _, p := range r.Pending {
		for _, o := range p.Outputs {
			if o.Outpoint() == k {
				return true
			}
		}
	}
	return false
}

func (r *importRecord) done(txid string, outs []bwallet.Output) {
	if !r.txids[txid] {
		r.txids[txid] = true
		r.Txids = append(r.Txids, txid)
	}
	for _, o := range outs {
		if k := o.Outpoint(); !r.outpoints[k] {
			r.outpoints[k] = true
			r.Outpoints = append(r.Outpoints, k)
		}
	}
	r.Pending = slices.DeleteFunc(r.Pending, func(p pendingImport) bool { return p.Txid == txid })
}

func (r *importRecord) save(home string) error {
	slices.Sort(r.Txids)
	slices.Sort(r.Outpoints)
	return writeAtomic(filepath.Join(home, importedFile), r)
}

// loadRecord reads the record, seeding it on first load.
func loadRecord(home string, pool *bwallet.Pool) (*importRecord, error) {
	r := &importRecord{}
	raw, err := os.ReadFile(filepath.Join(home, importedFile)) //nolint:gosec // the home
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, r); err != nil {
			return nil, fmt.Errorf("%s: %w", importedFile, err)
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	r.index()
	if r.Seeded {
		return r, nil
	}
	for _, o := range pool.Outputs() {
		r.done(o.TxID, []bwallet.Output{o})
	}
	ns, skipped, err := notices(home)
	if err != nil {
		return nil, err
	}
	r.skipped = skipped
	for _, n := range ns {
		if n.Sent != sentUnknown {
			r.done(n.Txid, nil)
		}
	}
	r.Seeded = true
	return r, r.save(home)
}

// notices are the withdrawals in the home's payments/; skipped are the
// files that cannot be read as one.
func notices(home string) (out []notice, skipped []string, err error) {
	m, err := filepath.Glob(filepath.Join(home, "payments", "*.json"))
	if err != nil {
		return nil, nil, err
	}
	out = make([]notice, 0, len(m))
	for _, p := range m {
		raw, err := os.ReadFile(p) //nolint:gosec // the home
		var n notice
		if err == nil {
			err = json.Unmarshal(raw, &n)
		}
		if err != nil || !validTxid(n.Txid) {
			skipped = append(skipped, p)
			continue
		}
		out = append(out, n)
	}
	return out, skipped, nil
}

// warnSkipped names the notices seeding could not read.
func (r *importRecord) warnSkipped(warn func(string, ...any)) {
	for _, p := range r.skipped {
		warn("HOST STAMPS: a withdrawal notice cannot be read and is left out of the import record; if its change is in the pool, do not fund -txid that withdrawal", "file", p)
	}
	r.skipped = nil
}

// beginWithdrawal records a withdrawal's change (its outputs paying
// change, as payer.Change adds them) as an import pending, before the
// payment is sent: a crash before finishWithdrawal leaves it for reconcile
// to put in the pool, never stranded. Its change comes in by the
// withdrawal, never by fund -txid.
func beginWithdrawal(home string, pool *bwallet.Pool, tx *transaction.Transaction, change *script.Script, warn func(string, ...any)) error {
	rec, err := loadRecord(home, pool)
	if err != nil {
		return err
	}
	rec.warnSkipped(warn)
	txid := tx.TxID().String()
	var outs []bwallet.Output
	for i, o := range tx.Outputs {
		if i > 0 && bytes.Equal(o.LockingScript.Bytes(), change.Bytes()) {
			outs = append(outs, bwallet.Output{TxID: txid, Vout: uint32(i), Satoshis: o.Satoshis, //nolint:gosec // an output index
				LockingScript: o.LockingScript.String(), Raw: tx.Hex(), Unproven: true})
		}
	}
	rec.Pending = slices.DeleteFunc(rec.Pending, func(p pendingImport) bool { return p.Txid == txid })
	rec.Pending = append(rec.Pending, pendingImport{Txid: txid, Outputs: outs})
	return rec.save(home)
}

// finishWithdrawal marks a withdrawal begun as done once payer.Change has
// put its change in the pool; with drop, one that was not sent is
// forgotten instead.
func finishWithdrawal(home string, pool *bwallet.Pool, txid string, drop bool) error {
	rec, err := loadRecord(home, pool)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(rec.Pending, func(p pendingImport) bool { return p.Txid == txid })
	switch {
	case i < 0 && drop:
		return nil
	case drop:
		rec.Pending = slices.Delete(rec.Pending, i, i+1)
	case i < 0:
		rec.done(txid, nil)
	default:
		rec.done(txid, rec.Pending[i].Outputs)
	}
	return rec.save(home)
}

// inFlight is what hoststamp's state file holds: the txids of its sheets
// (their change is the engine's own) and the pool coins sheets signed and
// not settled have taken.
func inFlight(home string) (sheets, coins map[string]bool, err error) {
	sheets, coins = map[string]bool{}, map[string]bool{}
	raw, err := os.ReadFile(filepath.Join(home, stateFile)) //nolint:gosec // the home
	if errors.Is(err, os.ErrNotExist) {
		return sheets, coins, nil
	}
	if err != nil {
		return nil, nil, err
	}
	type tree struct {
		Txid string `json:"txid"`
	}
	var st struct {
		Cur     *tree  `json:"current"`
		Trees   []tree `json:"trees"`
		Pending []struct {
			Tree tree           `json:"tree"`
			Coin bwallet.Output `json:"coin"`
		} `json:"pending"`
		// A reclaim's output pays the fund script; hoststamp puts it in
		// the pool itself. Taken are the mined ones, Reclaim the one in
		// flight.
		Taken   []string `json:"taken"`
		Reclaim *struct {
			Raw string `json:"raw"`
		} `json:"reclaim"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", stateFile, err)
	}
	if st.Cur != nil {
		sheets[st.Cur.Txid] = true
	}
	for _, t := range st.Trees {
		sheets[t.Txid] = true
	}
	for _, p := range st.Pending {
		sheets[p.Tree.Txid] = true
		coins[p.Coin.Outpoint()] = true
	}
	for _, id := range st.Taken {
		sheets[id] = true
	}
	if st.Reclaim != nil {
		tx, err := transaction.NewTransactionFromHex(st.Reclaim.Raw)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: the reclaim in flight: %w", stateFile, err)
		}
		sheets[tx.TxID().String()] = true
	}
	return sheets, coins, nil
}

// addPayment puts an imported payment in the pool once. A payment put in
// before, a withdrawal whose change the withdrawal put in, a sheet, or a
// reclaim of stamps (mined and taken, or in flight) is
// "already" and adds nothing. One with an output the pool held before or a
// sheet in flight holds is ErrImportRefused. Only the holder of the home
// calls it.
func addPayment(home string, pool *bwallet.Pool, im *bwallet.Import) (added int, already bool, err error) {
	rec, err := loadRecord(home, pool)
	if err != nil {
		return 0, false, err
	}
	if rec.txids[im.Txid] {
		return 0, true, nil
	}
	sheets, coins, err := inFlight(home)
	if err != nil {
		return 0, false, err
	}
	if sheets[im.Txid] {
		return 0, true, nil
	}
	for _, o := range im.Outputs {
		if k := o.Outpoint(); rec.held(k) || coins[k] {
			return 0, false, fmt.Errorf("%w: %s: output %s was in the pool before or pays a sheet in flight; adding it again could count coin already spent", ErrImportRefused, im.Txid, k)
		}
	}
	rec.Pending = append(rec.Pending, pendingImport{Txid: im.Txid, Outputs: im.Outputs})
	if err := rec.save(home); err != nil {
		return 0, false, err
	}
	if added, err = pool.Add(im.Outputs...); err != nil {
		return 0, false, err
	}
	rec.done(im.Txid, im.Outputs)
	return added, false, rec.save(home)
}

// reconcile settles imports a crash left between the record and the pool,
// before anything else takes from the pool: an output in the pool, in a
// sheet in flight, or spent on chain is done; one unspent and nowhere is
// added. An output the chain cannot answer for leaves the import pending
// (and its outputs refused) until the next start.
func reconcile(ctx context.Context, home string, pool *bwallet.Pool, spends nodeapi.SpendSource, warn func(string, ...any)) (settled int, err error) {
	rec, err := loadRecord(home, pool)
	if err != nil {
		return 0, err
	}
	rec.warnSkipped(warn)
	if len(rec.Pending) == 0 {
		return 0, nil
	}
	_, coins, err := inFlight(home)
	if err != nil {
		return 0, err
	}
	inPool := map[string]bool{}
	for _, o := range pool.Outputs() {
		inPool[o.Outpoint()] = true
	}
	for _, p := range slices.Clone(rec.Pending) {
		var add []bwallet.Output
		var perr error
		for _, o := range p.Outputs {
			if inPool[o.Outpoint()] || coins[o.Outpoint()] {
				continue
			}
			by, err := spends.Spender(ctx, o.TxID, o.Vout)
			if err != nil {
				perr = err
				break
			}
			if by == "" {
				add = append(add, o)
			}
		}
		if perr != nil {
			err = errors.Join(err, fmt.Errorf("the import of %s was interrupted and is not settled: %w", p.Txid, perr))
			continue
		}
		if _, aerr := pool.Add(add...); aerr != nil {
			err = errors.Join(err, aerr)
			continue
		}
		rec.done(p.Txid, p.Outputs)
		settled++
	}
	return settled, errors.Join(err, rec.save(home))
}

// inbox puts the payments in the home's inbox in its pool. It is used by
// the holder of the home only, from one goroutine.
type inbox struct {
	home string
	pool *bwallet.Pool
	// imp reads a mined payment to the fund script by txid
	// (bwallet.ImportTxid).
	imp func(ctx context.Context, txid string) (*bwallet.Import, error)
	// spends settles an import left pending (reconcile).
	spends     nodeapi.SpendSource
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
	if rec, err := loadRecord(b.home, b.pool); err == nil && len(rec.Pending) > 0 && b.spends != nil {
		if n, err := reconcile(ctx, b.home, b.pool, b.spends, b.warn); err != nil {
			b.warn("HOST STAMPS: an interrupted fund import is not settled; its coin is not added until it is", "err", err.Error())
		} else if n > 0 {
			b.info("host stamps: interrupted fund imports settled", "imports", n)
		}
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
	rec, err := loadRecord(b.home, b.pool)
	if err != nil {
		b.warn("HOST STAMPS: the record of payments imported cannot be read", "err", err.Error())
		return
	}
	if rec.txids[txid] {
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
		// before and is spent, or it was spent by a copy of this home.
		delete(b.said, txid)
		if rerr := os.Rename(path, path+spentSuffix); rerr != nil {
			b.warn("HOST STAMPS: a fund inbox file cannot be set aside", "file", path, "err", rerr.Error())
		}
		b.warn("HOST STAMPS: a payment in the fund inbox is spent already: it was in the pool before, or another copy of this home spent it", "txid", txid, "file", path+spentSuffix)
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
	if errors.Is(err, ErrImportRefused) {
		b.setAside(txid, "its coin may be the pool's already", "err", err.Error())
		return
	}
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

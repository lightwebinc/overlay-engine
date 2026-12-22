package hostevidence

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/homelock"
	"github.com/lightwebinc/bcommon/jsonwallet"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/walletfund"
	"github.com/lightwebinc/bcommon/wirewallet"
)

// walletTimeout bounds one call to the wallet. A spend can wait on its
// user's approval, so it is long.
const walletTimeout = 5 * time.Minute

// openWallet is the BRC-100 wallet at a URL, loopback only. Tests replace
// it.
var openWallet = func(url string) (wallet.Interface, error) {
	if err := wirewallet.CheckURL(strings.TrimPrefix(url, jsonwallet.Scheme)); err != nil {
		return nil, err
	}
	return jsonwallet.Open(Originator, url, walletTimeout)
}

// importPayment reads a wallet's payment for the pool once mined. Tests
// replace it.
var importPayment = walletfund.ImportWith

// usageError is a command used wrongly: exit 2.
type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return &usageError{fmt.Sprintf(format, a...)} }

const fundHelp = `usage: overlay-engine fund -wallet URL -sats N
       overlay-engine fund -txid TXID

Fund the engine's host stamp home, creating it if it does not exist. With
-wallet, the BRC-100 wallet at URL (loopback only; BSV Desktop:
json+http://127.0.0.1:3321) pays -sats satoshis to the home's fund address
and the payment is put in the pool once mined. With -txid, a mined payment
to the fund address is put in the pool. With neither, the home is created
and its fund address printed.

While the engine runs it holds the home, and fund does not wait for it:
with -txid the payment is dropped in the home's inbox, and with -wallet the
wallet pays the address in the home's fund.json and its payment is dropped
there. The running engine puts it in the pool once it has mined and its
chain view shows it (it asks every 30 s, for 24 h). With neither flag the
identity and fund address are printed. When the engine is stopped, fund
puts the payment in the pool itself, and any left in the inbox. The home
is ` + EnvHome + `, else "hoststamp" beside the store's index. A sheet is
mined through ` + EnvSettle + ` and asked of ` + EnvChain + `.`

const withdrawHelp = `usage: overlay-engine withdraw -wallet URL [-sats N] [-yes]
       overlay-engine withdraw -redeliver TXID [-wallet URL]

Pay the largest coin of the host stamp home's pool back to the BRC-100
wallet at URL (loopback only), as a BRC-29 payment handed over by the
wallet's internalizeAction. -sats N pays N and keeps the change; with no
-sats the coin is paid whole, less the fee. Without -yes nothing is spent.
With -yes every sheet of stamps is retired first: the coin of its unused
stamps is reclaimed into the pool at once, and of its used stamps 30 min
after its last carrier ends; -wait (default 2m) bounds the wait for each
reclaim to mine, and one not mined by then is reported in flight: run
withdraw again once it has mined. withdraw says what came back and, for what
still waits, the time it frees: only the pool is paid, so run withdraw
again after that time for the rest. The engine mints a new sheet when it
starts again. The notice is kept in the home's
payments/ directory; -redeliver hands an earlier payment over again. When
the network does not confirm it took a payment, the notice is kept marked
"sent": "unknown": the payment may still mine; if it does, hand it over with
-redeliver, which waits for it to mine and puts its change back in the
pool; if it does not, nothing was spent.`

// Main runs "fund" or "withdraw" with args, the settings read by get. It
// answers the exit code: 0, 1 for a failure, 2 for a usage error.
func Main(cmd string, args []string, get func(string) string, stdout, stderr io.Writer) int {
	ctx := context.Background()
	err := run(ctx, cmd, args, get, stdout, stderr)
	var ue *usageError
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.As(err, &ue):
		_, _ = fmt.Fprintf(stderr, "overlay-engine %s: %v\n", cmd, err)
		return 2
	default:
		_, _ = fmt.Fprintf(stderr, "overlay-engine %s: %v\n", cmd, err)
		return 1
	}
}

func run(ctx context.Context, cmd string, args []string, get func(string) string, stdout, stderr io.Writer) error {
	help := fundHelp
	if cmd == "withdraw" {
		help = withdrawHelp
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { _, _ = fmt.Fprintln(stderr, help); fs.PrintDefaults() }
	walletURL := fs.String("wallet", "", "the BRC-100 wallet, loopback only (BSV Desktop: json+http://127.0.0.1:3321)")
	sats := fs.Uint64("sats", 0, "satoshis to pay")
	var txid, redeliver *string
	var yes *bool
	var wait *time.Duration
	if cmd == "fund" {
		txid = fs.String("txid", "", "put this mined payment to the fund address in the pool")
	} else {
		wait = fs.Duration("wait", 2*time.Minute, "with -yes, how long to wait for each reclaim of host stamps to mine; one not mined is reported in flight")
		yes = fs.Bool("yes", false, "pay; without it, print what would be paid and spend nothing")
		redeliver = fs.String("redeliver", "", "hand an earlier withdrawal to the wallet again, by its txid; spends nothing")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if fs.NArg() > 0 {
		return usagef("%s takes flags only: it pays the home's own fund address or the wallet, never an address or a key", cmd)
	}
	s, err := Load(get)
	if err != nil {
		return usagef("%v", err)
	}
	if cmd == "fund" {
		switch {
		case *walletURL != "" && *txid != "":
			return usagef("fund takes one of -wallet and -txid")
		case *walletURL != "" && *sats == 0:
			return usagef("-wallet needs -sats: how many satoshis the wallet pays")
		case *walletURL == "" && *sats != 0:
			return usagef("-sats goes with -wallet")
		}
		if *sats != 0 && *sats < s.SheetMinSats() {
			sayShort(stdout, s.SheetMinSats())
		}
		return fund(ctx, s, *walletURL, *sats, *txid, stdout)
	}
	switch {
	case *redeliver != "" && (*sats != 0 || *yes):
		return usagef("-redeliver spends nothing: it takes no -sats and no -yes")
	case *redeliver == "" && *walletURL == "":
		return usagef("withdraw needs -wallet URL: the wallet paid")
	}
	// An interrupt ends the waits; what was sent is recorded and
	// taken up by the next run.
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return withdraw(ctx, s, *walletURL, *sats, *yes, *wait, *redeliver, stdout)
}

func say(w io.Writer, format string, a ...any) { _, _ = fmt.Fprintf(w, format+"\n", a...) }

// sayShort warns that a coin is too small to mint a sheet.
func sayShort(w io.Writer, need uint64) {
	say(w, "WARNING: a sheet needs one coin of at least %d sat; this coin cannot mint one, and coins are not combined", need)
}

// sayPoolShort warns when no coin in the pool can mint a sheet.
func sayPoolShort(w io.Writer, s Settings, p *bwallet.Pool) {
	if largest, need := largestPoolCoin(p), s.SheetMinSats(); largest < need {
		say(w, "WARNING: the pool's largest coin is %d sat; a sheet needs one coin of at least %d sat, and coins are not combined: no sheet can be minted. Fund one coin that large, or lower %s or %s", largest, need, EnvStamps, EnvSats)
	}
}

func fund(ctx context.Context, s Settings, walletURL string, sats uint64, txid string, out io.Writer) error {
	h, created, err := s.open(true)
	if errors.Is(err, homelock.ErrInUse) {
		return fundRunning(ctx, s, walletURL, sats, txid, out, err)
	}
	if err != nil {
		return err
	}
	defer h.unlock()
	// After any fund, a pool that cannot mint a sheet is said.
	defer sayPoolShort(out, s, h.e.Pool)
	addr, _ := h.e.FundAddress(h.e.Mainnet)
	if created {
		say(out, "created the host stamp home %s", s.Home)
	}
	say(out, "identity %s\nfund address %s\npool %d coin(s), %d sat", h.e.Signer().IdentityHex(), addr, h.e.Pool.Count(), h.e.Pool.Balance())
	waiting, err := inboxFiles(s.Home)
	if err != nil {
		return err
	}
	if walletURL == "" && txid == "" && len(waiting) == 0 {
		return nil
	}
	l, err := s.legs(func(string, ...any) {})
	if err != nil {
		return err
	}
	fundScript, err := h.e.Signer().FundScript()
	if err != nil {
		return err
	}
	if n, err := reconcile(ctx, s.Home, h.e.Pool, l.chain, func(msg string, args ...any) { say(out, "%s %v", msg, args) }); err != nil {
		return fmt.Errorf("an interrupted import is not settled, run again once the chain view answers: %w", err)
	} else if n > 0 {
		say(out, "settled %d interrupted import(s)", n)
	}
	if len(waiting) > 0 {
		// Payments dropped while the engine ran and not yet in the pool.
		sayKV := func(msg string, args ...any) { say(out, "%s %v", msg, args) }
		(&inbox{home: s.Home, pool: h.e.Pool, spends: l.chain, now: time.Now, info: sayKV, warn: sayKV,
			imp: func(ctx context.Context, txid string) (*bwallet.Import, error) {
				return bwallet.ImportTxid(ctx, txid, fundScript, l.chain, l.headers)
			}}).drain(ctx)
	}
	if walletURL == "" && txid == "" {
		return nil
	}
	if txid != "" {
		im, err := bwallet.ImportTxid(ctx, txid, fundScript, l.chain, l.headers)
		if err != nil {
			return err
		}
		return addImport(s, h, im, out)
	}
	w, err := openWallet(walletURL)
	if err != nil {
		return usagef("-wallet %s: %v", walletURL, err)
	}
	say(out, "asking the wallet at %s to pay %d sat into the pool (it may ask you to approve)", walletURL, sats)
	p, err := walletfund.Pay(ctx, w, Originator, fundScript, sats, "Fund the overlay engine host stamps")
	if err != nil {
		return fmt.Errorf("%w; if it pays after all, put it in the pool once mined with: overlay-engine fund -txid TXID", err)
	}
	say(out, "the wallet paid %d sat in %s; waiting for the block that mines it", sats, p.Txid)
	payer := &producer.Payer{Pool: h.e.Pool, Settler: l.settler, Chain: l.chain, Fees: mint.DefaultFees}
	im, err := importPayment(ctx, p, fundScript, l.headers, payer, l.chain, walletfund.Options{Notify: func(wait time.Duration, err error) {
		say(out, "the payment is mined and the chain view does not show it yet (%v); asking again in %s", err, wait.Round(time.Second))
	}})
	var pending *walletfund.PendingError
	switch {
	case errors.As(err, &pending):
		return fmt.Errorf("%v; put it in the pool once mined with: overlay-engine fund -txid %s", pending.Err, pending.Txid)
	case err != nil:
		return err
	}
	return addImport(s, h, im, out)
}

// fundRunning is fund while a running engine holds the home: a payment is
// dropped in the home's inbox for the engine to put in the pool. Without
// the engine's fund.json it is the "in use" error inUse.
func fundRunning(ctx context.Context, s Settings, walletURL string, sats uint64, txid string, out io.Writer, inUse error) error {
	fi, fundScript, err := readFundInfo(s.Home, s.Mainnet)
	if errors.Is(err, os.ErrNotExist) {
		return inUse
	}
	if err != nil {
		return err
	}
	// fund.json must be this home's: a stale or foreign one pays elsewhere.
	// The identity is read without the lock; nothing is written.
	own, err := bwallet.OpenIdentity(filepath.Join(s.Home, "identity.json"), &bwallet.Pool{}, Profile)
	if err != nil {
		return err
	}
	ownScript, err := own.Signer().FundScript()
	if err != nil {
		return err
	}
	if fi.Identity != own.Signer().IdentityHex() || !bytes.Equal(fundScript.Bytes(), ownScript.Bytes()) {
		return fmt.Errorf("%s in %s is not this home's (stale or foreign): nothing paid; restart the engine, which writes it anew", fundInfoFile, s.Home)
	}
	say(out, "the engine is running and holds the host stamp home %s\nidentity %s\nfund address %s", s.Home, fi.Identity, fi.Address)
	switch {
	case txid != "":
		txid = strings.ToLower(strings.TrimSpace(txid))
		if !validTxid(txid) {
			return usagef("-txid %q is not a transaction id", txid)
		}
	case walletURL != "":
		w, err := openWallet(walletURL)
		if err != nil {
			return usagef("-wallet %s: %v", walletURL, err)
		}
		say(out, "asking the wallet at %s to pay %d sat to the fund address (it may ask you to approve)", walletURL, sats)
		p, err := walletfund.Pay(ctx, w, Originator, fundScript, sats, "Fund the overlay engine host stamps")
		var pending *walletfund.PendingError
		switch {
		case errors.As(err, &pending):
			txid = pending.Txid
			say(out, "the wallet made the payment %s and did not finish sending it (%v)", txid, pending.Err)
		case err != nil:
			return fmt.Errorf("%w; if it pays after all, run: overlay-engine fund -txid TXID", err)
		default:
			txid = p.Txid
			say(out, "the wallet paid %d sat in %s", sats, txid)
		}
	default:
		return nil
	}
	path, err := dropInbox(s.Home, txid, time.Now())
	if err != nil {
		return fmt.Errorf("the payment %s is not in the inbox (%w); put it in the pool with: overlay-engine fund -txid %s", txid, err, txid)
	}
	say(out, "dropped %s in the inbox (%s): the running engine puts it in the pool once it is mined and its chain view shows it", txid, path)
	return nil
}

func addImport(s Settings, h *opened, im *bwallet.Import, out io.Writer) error {
	added, already, err := addPayment(h.home, h.e.Pool, im)
	if err != nil {
		return err
	}
	if already {
		say(out, "%s is in the pool already; pool %d coin(s), %d sat", im.Txid, h.e.Pool.Count(), h.e.Pool.Balance())
		return nil
	}
	var largest uint64
	for _, o := range im.Outputs {
		largest = max(largest, o.Satoshis)
	}
	if largest < s.SheetMinSats() {
		sayShort(out, s.SheetMinSats())
	}
	say(out, "imported %d output(s), %d sat, mined at height %d; pool %d coin(s), %d sat", added, im.Sats, im.Height, h.e.Pool.Count(), h.e.Pool.Balance())
	say(out, "start (or restart) the engine: it mints its host stamps from this pool")
	return nil
}

// notice is a withdrawal: what the wallet needs to take the payment.
type notice struct {
	Txid      string `json:"txid"`
	Wallet    string `json:"wallet"`
	Recipient string `json:"recipientIdentityKey"`
	Sender    string `json:"senderIdentityKey"`
	Prefix    string `json:"derivationPrefix"`
	Suffix    string `json:"derivationSuffix"`
	Satoshis  uint64 `json:"satoshis"`
	BeefHex   string `json:"beef"`
	Delivered bool   `json:"delivered,omitempty"`
	// Sent is sentUnknown when the network did not confirm it took the
	// payment: it may still mine.
	Sent string `json:"sent,omitempty"`
	// MinedHeight is the block a withdrawal of unknown submit was found
	// mined in, by -redeliver.
	MinedHeight uint32    `json:"minedHeight,omitempty"`
	At          time.Time `json:"at"`
}

// sentUnknown marks a notice whose payment the network did not confirm it
// took.
const sentUnknown = "unknown"

func noticePath(home, txid string) string { return filepath.Join(home, "payments", txid+".json") }

func writeNotice(home string, n *notice) (string, error) {
	path := noticePath(home, n.Txid)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	raw, err := json.MarshalIndent(n, "", "  ")
	if err != nil {
		return "", err
	}
	return path, os.WriteFile(path, append(raw, '\n'), 0o600)
}

func token() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b[:]), nil
}

// paymentSize is a signed withdrawal of one P2PKH input with change, and
// wholeSize one without, each with the two bytes the fee loop allows.
const (
	paymentSize = 226 + 2
	wholeSize   = 192 + 2
)

func withdraw(ctx context.Context, s Settings, walletURL string, sats uint64, yes bool, wait time.Duration, redeliver string, out io.Writer) error {
	h, _, err := s.open(false)
	if err != nil {
		return err
	}
	defer h.unlock()
	if redeliver != "" {
		return redeliverNotice(ctx, s, h, walletURL, redeliver, out)
	}
	w, err := openWallet(walletURL)
	if err != nil {
		return usagef("-wallet %s: %v", walletURL, err)
	}
	recipient, err := walletfund.Identity(ctx, w, Originator)
	if err != nil {
		return fmt.Errorf("the wallet at %s: %w", walletURL, err)
	}
	l, err := s.legs(func(string, ...any) {})
	if err != nil {
		return err
	}
	tip, err := l.headers.CurrentHeight(ctx)
	if err != nil {
		return fmt.Errorf("the header source: %w", err)
	}
	fees := mint.DefaultFees
	whole, err := fees.For(wholeSize)
	if err != nil {
		return err
	}
	// The cheap checks go first: a withdrawal that would fail retires
	// nothing.
	pend, err := pendingSheets(s.Home)
	if err != nil {
		return err
	}
	if len(pend) > 0 {
		say(out, "sheets of host stamps signed and not settled: %s", strings.Join(pend, ", "))
		if yes {
			return fmt.Errorf("withdraw: %d sheet(s) of host stamps are signed and not settled; their coin may still be in the pool's record: start the engine until they settle, then withdraw", len(pend))
		}
	}
	rc, rcErr := reclaimStatus(s.Home)
	if rcErr != nil {
		return rcErr
	}
	// A reclaim comes back as one coin: at most the stamps not yet back.
	if _, _, err := payable(sats, whole, max(largestCoin(h, tip), rc.backAtMost()), h); err != nil {
		return err
	}
	// The sheets are closed and what of their stamps can come back is put
	// in the pool first; only the pool is paid out. The home is locked, so
	// no engine runs it. tip was read once above: it only judges coinbase
	// maturity here (no sheet is minted), so a stale tip at worst leaves a
	// young coinbase coin out.
	if yes {
		host, err := newHost(s, h, l, func() uint32 { return tip }, wait, slog.New(slog.NewTextHandler(out, nil)))
		if err != nil {
			return err
		}
		if _, err := retireAll(ctx, host, out); err != nil {
			return err
		}
	} else {
		say(out, "with -yes every sheet of host stamps is retired first and its unused stamps reclaimed into the pool; now waiting %d sat, in flight %d sat", rc.WaitingSats, rc.InFlightSats)
	}
	pay, need, err := payable(sats, whole, largestCoin(h, tip), h)
	if err != nil {
		return err
	}
	if !yes {
		say(out, "would pay %d sat to the wallet at %s (identity %s) as a BRC-29 payment\nnothing was spent: run again with -yes", pay, walletURL, recipient)
		return nil
	}
	sg := h.e.Signer()
	n := &notice{Wallet: walletURL, Recipient: recipient, Sender: sg.IdentityHex(), At: time.Now().UTC()}
	if n.Prefix, err = token(); err != nil {
		return err
	}
	if n.Suffix, err = token(); err != nil {
		return err
	}
	dest, err := sg.PaymentDestination(ctx, recipient, n.Prefix, n.Suffix)
	if err != nil {
		return err
	}
	payer := &producer.Payer{Pool: h.e.Pool, Keys: map[string]*bwallet.Signer{sg.IdentityHex(): sg}, Kept: &producer.Kept{},
		Settler: l.settler, Chain: l.chain, Fees: fees, Tip: tip, Timeout: 30 * time.Minute}
	in, err := payer.TakeAtLeast(ctx, need)
	if err != nil {
		return fmt.Errorf("withdraw: %w", err)
	}
	change, err := sg.FundScript()
	if err != nil {
		payer.GiveBack()
		return err
	}
	tx, err := mint.Payment(ctx, dest, pay, in, change, fees)
	if err != nil {
		payer.GiveBack()
		return fmt.Errorf("withdraw: %w", err)
	}
	beef, err := funding.BEEF(tx)
	if err != nil {
		payer.GiveBack()
		return fmt.Errorf("withdraw: %w", err)
	}
	// The notice is on disk before the payment is on the network.
	n.Txid, n.Satoshis, n.BeefHex = tx.TxID().String(), tx.Outputs[0].Satoshis, hex.EncodeToString(beef)
	// The change is recorded pending before the payment is sent (and
	// before its notice, which a first load of the record would take as
	// done), and done once payer.Change has put it in the pool: a crash
	// between leaves it for reconcile, never stranded.
	if err := beginWithdrawal(s.Home, h.e.Pool, tx, change, func(msg string, args ...any) { say(out, "%s %v", msg, args) }); err != nil {
		payer.GiveBack()
		return err
	}
	path, err := writeNotice(s.Home, n)
	if err != nil {
		payer.GiveBack()
		return errors.Join(err, finishWithdrawal(s.Home, h.e.Pool, n.Txid, true))
	}
	if err := l.settler.Submit(ctx, tx); err != nil {
		// A refusal and a timeout look the same here: the payment may
		// still mine. The notice is kept, so the wallet can be handed it
		// then; the coin goes back to the pool, which drops it once it
		// finds it spent.
		payer.GiveBack()
		n.Sent = sentUnknown
		_, werr := writeNotice(s.Home, n)
		// -redeliver records its change once it has mined.
		werr = errors.Join(werr, finishWithdrawal(s.Home, h.e.Pool, n.Txid, true))
		return errors.Join(fmt.Errorf("withdraw: the network did not confirm it took the payment %s (%w); it may still mine. "+
			"If it mines, hand it to the wallet with: overlay-engine withdraw -redeliver %s, which also puts its change back in the pool; "+
			"if it does not, nothing was spent. The notice is kept at %s",
			n.Txid, err, n.Txid, path), werr)
	}
	say(out, "paid %d sat to the wallet at %s\n  txid   %s\n  notice %s", n.Satoshis, walletURL, n.Txid, path)
	derr := handOver(ctx, s.Home, w, n)
	mp, height, err := payer.Await(ctx, "payment", tx)
	switch {
	case errors.Is(err, producer.ErrRefused):
		payer.GiveBack()
		return errors.Join(fmt.Errorf("withdraw: the network refused the payment %s: %w", n.Txid, err), derr, finishWithdrawal(s.Home, h.e.Pool, n.Txid, true))
	case err != nil:
		payer.Change(tx, 0, nil)
		say(out, "the payment is broadcast and not known to be mined (%v)", err)
		return errors.Join(derr, finishWithdrawal(s.Home, h.e.Pool, n.Txid, false))
	}
	payer.Change(tx, height, mp)
	derr = errors.Join(derr, finishWithdrawal(s.Home, h.e.Pool, n.Txid, false))
	say(out, "  mined at height %d; pool %d coin(s), %d sat", height, h.e.Pool.Count(), h.e.Pool.Balance())
	return derr
}

// largestCoin is the pool's largest coin spendable at tip.
func largestCoin(h *opened, tip uint32) uint64 {
	var largest uint64
	for _, o := range h.e.Pool.Outputs() {
		if o.Spendable(tip) && o.Satoshis > largest {
			largest = o.Satoshis
		}
	}
	return largest
}

// payable is what a withdrawal of sats pays and takes from a coin of
// largest; sats 0 pays the coin whole less the fee.
func payable(sats, whole, largest uint64, h *opened) (pay, need uint64, err error) {
	pay, need = sats, sats+whole
	if pay == 0 {
		if largest <= whole {
			return 0, 0, fmt.Errorf("the pool holds no coin larger than the %d sat fee (pool: %d coin(s), %d sat)", whole, h.e.Pool.Count(), h.e.Pool.Balance())
		}
		pay, need = largest-whole, largest
	}
	if need > largest {
		return 0, 0, fmt.Errorf("the pool's largest coin is %d sat; %d sat and the %d sat fee do not fit in it", largest, pay, whole)
	}
	return pay, need, nil
}

// handOver gives the wallet the payment (internalizeAction) and records
// that it took it.
func handOver(ctx context.Context, home string, w wallet.Interface, n *notice) error {
	beef, err := hex.DecodeString(n.BeefHex)
	if err != nil {
		return err
	}
	if err := walletfund.Remit(ctx, w, Originator, beef, 0, n.Prefix, n.Suffix, n.Sender, "Overlay engine host stamp withdrawal"); err != nil {
		return fmt.Errorf("withdrawal %s is paid on chain and the wallet did not take it (%w): hand it over again with overlay-engine withdraw -redeliver %s", n.Txid, err, n.Txid)
	}
	n.Delivered = true
	_, err = writeNotice(home, n)
	return err
}

func redeliverNotice(ctx context.Context, s Settings, h *opened, walletURL, txid string, out io.Writer) error {
	home := s.Home
	if len(txid) != 64 || strings.Trim(txid, "0123456789abcdef") != "" {
		return usagef("-redeliver %q is not a transaction id", txid)
	}
	raw, err := os.ReadFile(noticePath(home, txid))
	if err != nil {
		return fmt.Errorf("no withdrawal %s in this home: %w", txid, err)
	}
	var n notice
	if err := json.Unmarshal(raw, &n); err != nil {
		return err
	}
	if walletURL == "" {
		walletURL = n.Wallet
	}
	w, err := openWallet(walletURL)
	if err != nil {
		return usagef("-wallet %s: %v", walletURL, err)
	}
	if n.Sent == sentUnknown {
		if err := proveLate(ctx, s, h, &n, out); err != nil {
			return err
		}
	}
	if err := handOver(ctx, home, w, &n); err != nil {
		return err
	}
	say(out, "withdrawal %s handed to the wallet at %s", txid, walletURL)
	return nil
}

// proveLate is a withdrawal whose submit was not confirmed: it is handed
// over only once mined, with its proof in the BEEF. One not mined is
// refused: it may mine yet, or its coin paid something else.
func proveLate(ctx context.Context, s Settings, h *opened, n *notice, out io.Writer) error {
	l, err := s.legs(func(string, ...any) {})
	if err != nil {
		return err
	}
	beef, err := hex.DecodeString(n.BeefHex)
	if err != nil {
		return err
	}
	tx, err := transaction.NewTransactionFromBEEF(beef)
	if err != nil {
		return fmt.Errorf("withdrawal %s: its BEEF: %w", n.Txid, err)
	}
	mp, height, err := l.chain.Proof(ctx, n.Txid)
	if errors.Is(err, nodeapi.ErrNotMined) {
		for _, in := range tx.Inputs {
			by, serr := l.chain.Spender(ctx, in.SourceTXID.String(), in.SourceTxOutIndex)
			if serr == nil && by != "" && by != n.Txid {
				return fmt.Errorf("withdrawal %s never mined: its coin %s.%d was spent by %s; nothing was paid to the wallet, and nothing is handed over", n.Txid, in.SourceTXID, in.SourceTxOutIndex, by)
			}
		}
		return fmt.Errorf("withdrawal %s is not mined: wait for a block and run this again; if it never mines it was dropped or double-spent, and nothing was spent", n.Txid)
	}
	if err != nil {
		return fmt.Errorf("withdrawal %s: its proof: %w", n.Txid, err)
	}
	if err := nodeapi.CheckProof(ctx, mp, n.Txid, l.headers); err != nil {
		return fmt.Errorf("withdrawal %s: %w", n.Txid, err)
	}
	tx.MerklePath = mp
	if beef, err = funding.BEEF(tx); err != nil {
		return err
	}
	n.BeefHex, n.MinedHeight = hex.EncodeToString(beef), height
	if _, err := writeNotice(s.Home, n); err != nil {
		return err
	}
	// Its change goes back in the pool, once: not if fund -txid put it
	// there already.
	rec, err := loadRecord(s.Home, h.e.Pool)
	if err != nil {
		return err
	}
	if rec.txids[n.Txid] {
		say(out, "withdrawal %s mined at height %d after all; its change is in the pool already", n.Txid, height)
		return nil
	}
	sg := h.e.Signer()
	change, err := sg.FundScript()
	if err != nil {
		return err
	}
	before := h.e.Pool.Balance()
	if err := beginWithdrawal(s.Home, h.e.Pool, tx, change, func(msg string, args ...any) { say(out, "%s %v", msg, args) }); err != nil {
		return err
	}
	(&producer.Payer{Pool: h.e.Pool, Keys: map[string]*bwallet.Signer{sg.IdentityHex(): sg}}).Change(tx, height, mp)
	if err := finishWithdrawal(s.Home, h.e.Pool, n.Txid, false); err != nil {
		return err
	}
	say(out, "withdrawal %s mined at height %d after all; its change, %d sat, is back in the pool", n.Txid, height, h.e.Pool.Balance()-before)
	return nil
}

// pendingSheets are the sheets hoststamp signed and has not settled, by
// txid, from its state file in the home.
func pendingSheets(home string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(home, stateFile)) //nolint:gosec // the home
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var st struct {
		Pending []struct {
			Tree struct {
				Txid string `json:"txid"`
			} `json:"tree"`
		} `json:"pending"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("%s: %w", stateFile, err)
	}
	out := make([]string, 0, len(st.Pending))
	for _, p := range st.Pending {
		out = append(out, p.Tree.Txid)
	}
	return out, nil
}

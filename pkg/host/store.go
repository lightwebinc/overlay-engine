package host

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/termsroute"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// The store CLI (the store command of a binary; overlay-engine below stands
// for its name): there is no SQL to reach for with Pebble, so this is how an
// operator looks inside a store and maintains it.
//
//	overlay-engine store stats [-files] [-engine URL]
//	overlay-engine store get <txid.vout> [-beef]
//	overlay-engine store scan <topic> [-since N] [-limit N] [-spent|-all]
//	overlay-engine store check [-repair -yes]                            -repair: engine stopped
//	overlay-engine store checkpoint <dir> [-no-blobs]                    engine stopped
//	overlay-engine store checkpoint <name> -engine URL [-no-blobs]       a running engine writes it
//	overlay-engine store restore <checkpoint dir> -yes                   engine stopped
//	overlay-engine store gc [-dry-run] [-rowless] [-engine URL]
//	overlay-engine store prune [-dry-run] [-keep-hours N] [-engine URL]
//	overlay-engine store drop-topic <topic> -yes                         engine stopped
//
// -index and -blobs default to OVERLAY_STORE_INDEX and OVERLAY_STORE_BLOBS
// (the engine's own environment file: `set -a; . /etc/overlay-engine.env`),
// and the module state directories to OVERLAY_STATE_DIRS or each mounted
// module's <MODULE>_STATE_DIR. A running engine holds the Pebble index
// locked; -engine asks that engine (its /admin routes, loopback only)
// instead of opening the store.
func storeMain(name, version string, args []string) int {
	fs := flag.NewFlagSet("store", flag.ContinueOnError)
	index := fs.String("index", os.Getenv("OVERLAY_STORE_INDEX"), "index URL (pebble:///dir or sqlite:///file.db)")
	blobs := fs.String("blobs", os.Getenv("OVERLAY_STORE_BLOBS"), "blob URL (file:///dir)")
	beef := fs.Bool("beef", false, "get: print the BEEF as hex")
	since := fs.Uint64("since", 0, "scan: first score (inclusive)")
	limit := fs.Uint("limit", 100, "scan: rows (0 = all)")
	spent := fs.Bool("spent", false, "scan: spent rows instead of unspent")
	all := fs.Bool("all", false, "scan: every row in key order (since ignored)")
	engineURL := fs.String("engine", "", "stats, checkpoint, gc, prune: a running engine's URL to ask instead of opening the store")
	noBlobs := fs.Bool("no-blobs", false, "checkpoint: the index and the module state, no blob snapshot")
	files := fs.Bool("files", false, "stats: count the blob files too (a walk of the blob directory)")
	dryRun := fs.Bool("dry-run", false, "gc, prune: count and report, remove nothing")
	rowless := fs.Bool("rowless", false, "gc: also remove the blobs of transactions no row refers to that an applied record still names")
	keepHours := fs.Float64("keep-hours", 0, "prune: keep this many hours for this pass instead of OVERLAY_ANYTX_KEEP_HOURS (0: the configured keep)")
	yes := fs.Bool("yes", false, "drop-topic, restore, check -repair: really do it")
	repair := fs.Bool("repair", false, "check: repair the clearly torn (empty, zeros, short) and missing blobs it finds (docs/storage.md, \"Power loss and torn blobs\"); with -yes, engine stopped")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: "+name+" store [flags] <stats|get <outpoint>|scan <topic>|check [-repair -yes]|checkpoint <dir|name>|restore <dir> -yes|gc|prune|drop-topic <topic> -yes>")
		fs.PrintDefaults()
	}
	// Allow flags after the subcommand too.
	var pos []string
	rest := args
	for len(rest) > 0 {
		if err := fs.Parse(rest); err != nil {
			return 2
		}
		rest = fs.Args()
		if len(rest) == 0 {
			break
		}
		pos = append(pos, rest[0])
		rest = rest[1:]
	}
	if len(pos) == 0 {
		fs.Usage()
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()

	// Through a running engine: no store opened here.
	if *engineURL != "" {
		switch pos[0] {
		case "checkpoint":
			if len(pos) < 2 {
				fmt.Fprintln(os.Stderr, "checkpoint: a name (one path component under the engine's backup directory) is required")
				return 2
			}
			return remoteCheckpoint(ctx, *engineURL, pos[1], !*noBlobs)
		case "gc":
			return remoteGC(ctx, *engineURL, *dryRun, *rowless)
		case "prune":
			return remotePrune(ctx, *engineURL, *dryRun, *keepHours)
		case "stats":
			return remoteStats(ctx, *engineURL, *files)
		}
		fmt.Fprintf(os.Stderr, "store %s: -engine is for stats, checkpoint, gc and prune\n", pos[0])
		return 2
	}
	if *index == "" || *blobs == "" {
		fmt.Fprintln(os.Stderr, "store: -index and -blobs (or OVERLAY_STORE_INDEX / OVERLAY_STORE_BLOBS) are required")
		return 2
	}
	modules := []string{"anytx"}
	if v := strings.TrimSpace(os.Getenv("OVERLAY_MODULES")); v != "" {
		modules = strings.Split(v, ",")
		for i := range modules {
			modules[i] = strings.TrimSpace(modules[i])
		}
	}
	states, err := config.StateDirs(os.Getenv, modules)
	if err != nil {
		fmt.Fprintf(os.Stderr, "store: %v\n", err)
		return 2
	}
	if pos[0] == "restore" {
		if len(pos) < 2 || !*yes {
			fmt.Fprintln(os.Stderr, "restore: a checkpoint directory and -yes are required; the index and the module state directories in place are moved aside and the checkpoint's put back (engine stopped)")
			return 2
		}
		return storeRestore(ctx, pos[1], *index, *blobs, states)
	}
	s, err := store.Open(ctx, store.Config{IndexURL: *index, BlobsURL: *blobs, CacheMB: 64})
	if err != nil {
		fmt.Fprintf(os.Stderr, "store: %v\n", err)
		if errors.Is(err, store.ErrLocked) {
			fmt.Fprintln(os.Stderr, "store: the engine holds the index; stop it, or ask it with -engine http://127.0.0.1:8280 (stats, checkpoint, gc, prune)")
		}
		return 1
	}
	defer func() { _ = s.Close() }()

	switch pos[0] {
	case "stats":
		st, err := s.Stats(ctx, true)
		if err != nil {
			fmt.Fprintf(os.Stderr, "stats: %v\n", err)
			return 1
		}
		return printStats(st)
	case "get":
		if len(pos) < 2 {
			fmt.Fprintln(os.Stderr, "get: an outpoint txid.vout is required")
			return 2
		}
		return storeGet(ctx, s, pos[1], *beef)
	case "scan":
		if len(pos) < 2 {
			fmt.Fprintln(os.Stderr, "scan: a topic is required")
			return 2
		}
		var sp *bool
		if !*all {
			v := *spent
			sp = &v
		}
		return storeScan(ctx, s, pos[1], *since, uint32(*limit), sp) //nolint:gosec // a CLI flag
	case "check":
		if *repair && !*yes {
			fmt.Fprintln(os.Stderr, "check -repair: -yes is required; the unspent rows of each clearly torn or missing blob are removed (the objects stay out of their topics until levelled) and the files set aside under the blob root's torn/ (engine stopped). A start of the engine repairs clearly torn blobs and admits the objects again, up to its limit")
			return 2
		}
		return storeCheck(ctx, s, *repair)
	case "drop-topic":
		// Hands a topic to another module: every row and applied record of
		// it goes, so the objects replayed through the engine are decided
		// afresh by the topic's new manager. The engine must be stopped.
		if len(pos) < 2 || !*yes {
			fmt.Fprintln(os.Stderr, "drop-topic: a topic and -yes are required; every row and applied record of the topic is forgotten")
			return 2
		}
		rows, applied, err := s.DropTopic(ctx, pos[1])
		if err != nil {
			fmt.Fprintf(os.Stderr, "drop-topic: %v (after %d rows, %d applied records)\n", err, rows, applied)
			return 1
		}
		fmt.Printf("dropped %s: %d rows, %d applied records (their blobs stay until store gc)\n", pos[1], rows, applied)
		return 0
	case "checkpoint":
		if len(pos) < 2 {
			fmt.Fprintln(os.Stderr, "checkpoint: a destination directory is required")
			return 2
		}
		res, err := s.Checkpoint(ctx, pos[1], store.CheckpointOptions{Blobs: !*noBlobs, States: states, Version: version})
		if err != nil {
			fmt.Fprintf(os.Stderr, "checkpoint: %v\n", err)
			return 1
		}
		return printCheckpoint(res)
	case "gc":
		res, err := s.GC(ctx, store.GCOptions{DryRun: *dryRun, Rowless: *rowless})
		printGC(res)
		if err != nil {
			fmt.Fprintf(os.Stderr, "gc: %v\n", err)
			return 1
		}
		return 0
	case "prune":
		topics, keep, err := directPrune()
		if err != nil {
			fmt.Fprintf(os.Stderr, "prune: %v\n", err)
			return 2
		}
		if *keepHours > 0 {
			keep = time.Duration(*keepHours * float64(time.Hour))
		}
		res, err := s.Prune(ctx, store.PruneOptions{Topics: topics, Keep: keep, DryRun: *dryRun})
		printPrune(res)
		if err != nil {
			fmt.Fprintf(os.Stderr, "prune: %v\n", err)
			return 1
		}
		return 0
	}
	fs.Usage()
	return 2
}

// directPrune is the anytx retention's topics and keep read from the
// environment, for a stopped engine's store: anytx's topics
// (OVERLAY_ANYTX_TOPICS, or OVERLAY_TOPICS when anytx is the only module)
// that OVERLAY_ANYTX_KEEP_TOPICS names.
func directPrune() ([]string, time.Duration, error) {
	get := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	hours, err := strconv.ParseUint(get("OVERLAY_ANYTX_KEEP_HOURS", "24"), 10, 32)
	if err != nil || hours == 0 {
		return nil, 0, errors.New("OVERLAY_ANYTX_KEEP_HOURS is 0 or not a number: the retention is off")
	}
	anytx := get("OVERLAY_ANYTX_TOPICS", "")
	if anytx == "" {
		if m := get("OVERLAY_MODULES", "anytx"); m != "anytx" {
			return nil, 0, errors.New("anytx's topics are unknown (OVERLAY_ANYTX_TOPICS unset beside other modules): ask the running engine with -engine")
		}
		anytx = get("OVERLAY_TOPICS", "")
	}
	globs := strings.Split(get("OVERLAY_ANYTX_KEEP_TOPICS", "tm_lab_*"), ",")
	var topics []string
	for _, t := range strings.Split(anytx, ",") {
		t = strings.TrimSpace(t)
		for _, g := range globs {
			if ok, _ := path.Match(strings.TrimSpace(g), t); ok && t != "" {
				topics = append(topics, t)
				break
			}
		}
	}
	if len(topics) == 0 {
		return nil, 0, errors.New("no topic anytx manages matches OVERLAY_ANYTX_KEEP_TOPICS")
	}
	return topics, time.Duration(hours) * time.Hour, nil
}

func storeRestore(ctx context.Context, dir, index, blobs string, states map[string]string) int {
	aside := time.Now().UTC().Format("20060102T150405Z")
	res, err := store.Restore(ctx, dir, store.RestoreOptions{IndexURL: index, BlobsURL: blobs, States: states,
		KeepLive: []string{termsroute.LedgerFile, termsroute.UnsettleableFile}, Aside: aside})
	for _, w := range res.Warnings {
		fmt.Fprintf(os.Stderr, "restore: %s\n", w)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "restore: %v\n", err)
		return 1
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	_, _ = fmt.Fprintf(w, "index\t%s (the one in place: %s)\n", res.Index, orNone(res.IndexAside))
	_, _ = fmt.Fprintf(w, "blobs\t%d linked back, %d held already\n", res.BlobsLinked, res.BlobsHeld)
	names := make([]string, 0, len(res.States))
	for n := range res.States {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		st := res.States[n]
		line := fmt.Sprintf("%s: %d files", st.Dir, st.Files)
		if st.Absent {
			line = st.Dir + ": absent in the checkpoint"
		}
		if len(st.KeptLive) > 0 {
			line += ", kept live: " + strings.Join(st.KeptLive, ", ")
		}
		_, _ = fmt.Fprintf(w, "state %s\t%s (the one in place: %s)\n", n, line, orNone(st.Aside))
	}
	if rc := flush(w); rc != 0 {
		return rc
	}
	fmt.Println("start the engine: catch-up brings what the peers admitted since the checkpoint; remove the .pre-restore-" + aside + " copies once it serves")
	return 0
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

func printStats(st store.StatsReport) int {
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	_, _ = fmt.Fprintf(w, "index\t%s\n", st.Backend)
	if st.Meta != nil {
		_, _ = fmt.Fprintf(w, "network\t%s\ngenesis\t%s\ncreated\t%s\n", st.Meta.Network, st.Meta.Genesis, st.Meta.Created)
	}
	_, _ = fmt.Fprintf(w, "transactions\t%d (blob held %d, %d bytes; all spent and held %d)\n", st.Transactions, st.WithBlob, st.BlobBytes, st.Candidates)
	_, _ = fmt.Fprintf(w, "applied\t%d\n", st.Applied)
	if st.Files >= 0 {
		_, _ = fmt.Fprintf(w, "blob files\t%d (%d bytes)\n", st.Files, st.FileBytes)
	}
	topics := make([]string, 0, len(st.Topics))
	for t := range st.Topics {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		_, _ = fmt.Fprintf(w, "topic %s\t%d outputs, %d unspent\n", t, st.Topics[t].Outputs, st.Topics[t].Unspent)
	}
	return flush(w)
}

func printCheckpoint(res store.CheckpointResult) int {
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	_, _ = fmt.Fprintf(w, "checkpoint\t%s\n", res.Dir)
	_, _ = fmt.Fprintf(w, "pause\t%.1f ms (admissions and index writes held)\n", res.PauseMS)
	_, _ = fmt.Fprintf(w, "took\t%.0f ms\n", res.TookMS)
	if res.Blobs {
		_, _ = fmt.Fprintf(w, "blobs\t%d files linked\n", res.BlobFiles)
	} else {
		_, _ = fmt.Fprintf(w, "blobs\tnone (-no-blobs)\n")
	}
	names := make([]string, 0, len(res.States))
	for n := range res.States {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		st := res.States[n]
		if st.Absent {
			_, _ = fmt.Fprintf(w, "state %s\t%s absent\n", n, st.Dir)
			continue
		}
		_, _ = fmt.Fprintf(w, "state %s\t%s: %d files, %d bytes\n", n, st.Dir, st.Files, st.Bytes)
	}
	return flush(w)
}

func printGC(res store.GCResult) {
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	mode := "removed"
	if res.DryRun {
		mode = "dry run: nothing removed"
	}
	_, _ = fmt.Fprintf(w, "gc\t%s; %d transactions and %d blob files read in %.1f s\n", mode, res.Transactions, res.Files, res.TookMS/1000)
	_, _ = fmt.Fprintf(w, "class\tfound\tbytes\tremoved\tremoved bytes\n")
	for _, c := range []struct {
		name string
		c    store.GCClass
	}{{"dropped", res.Dropped}, {"rowless", res.RowlessTxs}, {"unreferenced", res.Unreferenced}, {"meta", res.Metas}, {"temp", res.Temp}, {"protected", res.Protected}} {
		_, _ = fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\n", c.name, c.c.Found, c.c.Bytes, c.c.Removed, c.c.RemovedBytes)
	}
	_ = w.Flush()
	if !res.Rowless && res.RowlessTxs.Found > 0 {
		fmt.Println("rowless blobs are kept (an applied record still names each; -rowless removes them, or block retention once proven deep)")
	}
}

func printPrune(res store.PruneResult) {
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	mode := "removed"
	if res.DryRun {
		mode = "dry run: older than the cut, nothing removed"
	}
	_, _ = fmt.Fprintf(w, "prune\t%s; cut %s; %.1f s\n", mode, res.Cut.Format(time.RFC3339), res.TookMS/1000)
	topics := make([]string, 0, len(res.Topics))
	for t := range res.Topics {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		pt := res.Topics[t]
		oldest := "none left"
		if pt.OldestSeconds >= 0 {
			oldest = fmt.Sprintf("oldest left %.0f s", pt.OldestSeconds)
		}
		extra := ""
		if res.DryRun {
			extra = fmt.Sprintf(", %d transactions", pt.Transactions)
		}
		_, _ = fmt.Fprintf(w, "topic %s\t%d outputs, %d applied records%s; %s\n", t, pt.Outputs, pt.Applied, extra, oldest)
	}
	if !res.DryRun {
		_, _ = fmt.Fprintf(w, "transactions forgotten\t%d (%d blobs, %d bytes)\n", res.Transactions, res.Blobs, res.BlobBytes)
	}
	_ = w.Flush()
}

func flush(w *tabwriter.Writer) int {
	if err := w.Flush(); err != nil {
		return 1
	}
	return 0
}

func storeGet(ctx context.Context, s *store.Store, raw string, withBeef bool) int {
	op, err := transaction.OutpointFromString(raw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "get: %q is not txid.vout\n", raw)
		return 2
	}
	recs, err := s.Index.Get(ctx, *op, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "get: %v\n", err)
		return 1
	}
	if len(recs) == 0 {
		fmt.Println("not found")
		return 1
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	for _, r := range recs {
		printRecord(w, r)
	}
	meta, _ := s.Index.Tx(ctx, op.Txid)
	if meta != nil {
		_, _ = fmt.Fprintf(w, "blob\theld=%v bytes=%d all_spent=%v\n", meta.Blob, meta.BlobBytes, meta.AllSpent)
	}
	if rc := flush(w); rc != 0 {
		return rc
	}
	if withBeef {
		b, err := s.Blobs.Get(ctx, op.Txid)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get: blob: %v\n", err)
			return 1
		}
		if b == nil {
			fmt.Println("beef: absent")
			return 0
		}
		_, reason, repairable, err := s.BlobState(ctx, op.Txid)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get: blob: %v\n", err)
			return 1
		}
		if reason != "" {
			fmt.Printf("beef: TORN (%s, %d bytes, repairable %v); never served (docs/storage.md, \"Power loss and torn blobs\")\n", reason, len(b), repairable)
			return 1
		}
		fmt.Println(hex.EncodeToString(b))
	}
	return 0
}

func printRecord(w io.Writer, r *store.Record) {
	spend := "-"
	if r.SpendTxid != nil {
		spend = r.SpendTxid.String()
	}
	root := "-"
	if r.MerkleRoot != nil {
		root = r.MerkleRoot.String()
	}
	_, _ = fmt.Fprintf(w, "%s\t%s\tspent=%v\tscore=%d\theight=%d\tstate=%s\tspend=%s\troot=%s\tconsumed=%d\tconsumed_by=%d\tancillary=%d\n",
		r.Outpoint.String(), r.Topic, r.Spent, r.Score, r.BlockHeight, engine.MerkleState(r.MerkleState), spend, root,
		len(r.OutputsConsumed), len(r.ConsumedBy), len(r.AncillaryTxids))
}

func storeScan(ctx context.Context, s *store.Store, topic string, since uint64, limit uint32, spent *bool) int {
	recs, err := s.Index.Scan(ctx, topic, since, limit, spent)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scan: %v\n", err)
		return 1
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	for _, r := range recs {
		printRecord(w, r)
	}
	if rc := flush(w); rc != 0 {
		return rc
	}
	fmt.Fprintf(os.Stderr, "%d rows\n", len(recs))
	return 0
}

func storeCheck(ctx context.Context, s *store.Store, repair bool) int {
	rep, err := s.Check(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check: %v\n", err)
		return 1
	}
	fmt.Println(rep.String())
	for _, h := range rep.MissingBlobs {
		fmt.Printf("missing blob\t%s\n", h.String())
	}
	for _, tb := range rep.TornBlobs {
		action := "repairable"
		if !tb.Repairable {
			action = "not repaired (not clearly torn: look at it)"
		}
		fmt.Printf("torn blob\t%s\t%s\t%s\t%s\n", tb.Txid.String(), tb.Reason, action, tb.Why)
	}
	for _, r := range rep.OrphanRows {
		fmt.Printf("orphan row\t%s\n", r)
	}
	for _, h := range rep.Unreferenced {
		fmt.Printf("unreferenced blob\t%s\n", h.String())
	}
	if repair && (len(rep.TornBlobs) > 0 || len(rep.MissingBlobs) > 0) {
		done, err := s.RepairBlobs(ctx, rep.Repairable(), true)
		for _, r := range done {
			fmt.Printf("repaired\t%s\t%s\trows %d\ttopics %s\tset aside %s\n", r.Txid.String(), r.Reason, r.Rows,
				cmp.Or(strings.Join(r.Topics, ","), "-"), cmp.Or(r.Quarantined, "-"))
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "check -repair: %v (after %d)\n", err, len(done))
			return 1
		}
		fmt.Printf("repaired %d; the topics listed do not admit these objects again until levelled (docs/storage.md, \"Power loss and torn blobs\"); a start of the engine repairs and readmits what this leaves\n", len(done))
		if len(rep.OrphanRows) > 0 || len(rep.Repairable()) < len(rep.TornBlobs)+len(rep.MissingBlobs) {
			return 1
		}
		return 0
	}
	if !rep.OK() {
		return 1
	}
	return 0
}

// admin asks a running engine's /admin route and decodes its answer.
func admin(ctx context.Context, engineURL, method, route string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(engineURL, "/")+route, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error  string          `json:"error"`
			Result json.RawMessage `json:"result"`
		}
		_ = json.Unmarshal(b, &e)
		if len(e.Result) > 0 && out != nil {
			_ = json.Unmarshal(e.Result, out)
		}
		if e.Error == "" {
			e.Error = strings.TrimSpace(string(b))
		}
		return fmt.Errorf("the engine answered %d: %s", resp.StatusCode, e.Error)
	}
	return json.Unmarshal(b, out)
}

func remoteCheckpoint(ctx context.Context, engineURL, name string, blobs bool) int {
	var res store.CheckpointResult
	if err := admin(ctx, engineURL, http.MethodPost, "/admin/checkpoint", map[string]any{"name": name, "blobs": blobs}, &res); err != nil {
		fmt.Fprintf(os.Stderr, "checkpoint: %v\n", err)
		return 1
	}
	return printCheckpoint(res)
}

func remoteGC(ctx context.Context, engineURL string, dryRun, rowless bool) int {
	var res store.GCResult
	err := admin(ctx, engineURL, http.MethodPost, "/admin/gc", map[string]bool{"dry_run": dryRun, "rowless": rowless}, &res)
	printGC(res)
	if err != nil {
		fmt.Fprintf(os.Stderr, "gc: %v\n", err)
		return 1
	}
	return 0
}

func remotePrune(ctx context.Context, engineURL string, dryRun bool, keepHours float64) int {
	var res store.PruneResult
	err := admin(ctx, engineURL, http.MethodPost, "/admin/prune", map[string]any{"dry_run": dryRun, "keep_hours": keepHours}, &res)
	if res.Topics != nil {
		printPrune(res)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "prune: %v\n", err)
		return 1
	}
	return 0
}

func remoteStats(ctx context.Context, engineURL string, files bool) int {
	var st store.StatsReport
	route := "/admin/stats"
	if files {
		route += "?files=1"
	}
	if err := admin(ctx, engineURL, http.MethodGet, route, nil, &st); err != nil {
		fmt.Fprintf(os.Stderr, "stats: %v\n", err)
		return 1
	}
	return printStats(st)
}

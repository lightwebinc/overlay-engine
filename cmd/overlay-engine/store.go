package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// The store CLI: there is no SQL to reach for with Pebble, so this is how an
// operator looks inside a store.
//
//	overlay-engine store stats
//	overlay-engine store get <txid.vout> [-beef]
//	overlay-engine store scan <topic> [-since N] [-limit N] [-spent|-all]
//	overlay-engine store check
//	overlay-engine store checkpoint <dir> [-engine http://127.0.0.1:8280] [-no-blobs]
//	overlay-engine store drop-topic <topic> -yes
//
// -index and -blobs default to OVERLAY_STORE_INDEX and OVERLAY_STORE_BLOBS
// (the engine's own environment file: `set -a; . /etc/overlay-engine.env`).
// A running engine holds the Pebble index locked; `checkpoint -engine URL`
// asks that engine to write the checkpoint instead of opening the index.
func storeMain(args []string) int {
	fs := flag.NewFlagSet("store", flag.ContinueOnError)
	index := fs.String("index", os.Getenv("OVERLAY_STORE_INDEX"), "index URL (pebble:///dir or sqlite:///file.db)")
	blobs := fs.String("blobs", os.Getenv("OVERLAY_STORE_BLOBS"), "blob URL (file:///dir)")
	beef := fs.Bool("beef", false, "get: print the BEEF as hex")
	since := fs.Uint64("since", 0, "scan: first score (inclusive)")
	limit := fs.Uint("limit", 100, "scan: rows (0 = all)")
	spent := fs.Bool("spent", false, "scan: spent rows instead of unspent")
	all := fs.Bool("all", false, "scan: every row in key order (since ignored)")
	engineURL := fs.String("engine", "", "checkpoint: a running engine's URL to ask instead of opening the index")
	noBlobs := fs.Bool("no-blobs", false, "checkpoint: index only, no blob snapshot (direct mode)")
	yes := fs.Bool("yes", false, "drop-topic: really forget the topic")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: overlay-engine store [flags] <stats|get <outpoint>|scan <topic>|check|checkpoint <dir>|drop-topic <topic> -yes>")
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	// Checkpoint through a running engine needs no store at all.
	if pos[0] == "checkpoint" && *engineURL != "" {
		if len(pos) < 2 {
			fmt.Fprintln(os.Stderr, "checkpoint: a name (one path component under the engine's backup directory) is required")
			return 2
		}
		return remoteCheckpoint(ctx, *engineURL, pos[1])
	}
	if *index == "" || *blobs == "" {
		fmt.Fprintln(os.Stderr, "store: -index and -blobs (or OVERLAY_STORE_INDEX / OVERLAY_STORE_BLOBS) are required")
		return 2
	}
	s, err := store.Open(ctx, store.Config{IndexURL: *index, BlobsURL: *blobs, CacheMB: 64})
	if err != nil {
		fmt.Fprintf(os.Stderr, "store: %v\n", err)
		if errors.Is(err, store.ErrLocked) {
			fmt.Fprintln(os.Stderr, "store: the engine holds the index; stop it, or for a checkpoint use -engine http://127.0.0.1:8280")
		}
		return 1
	}
	defer s.Close()

	switch pos[0] {
	case "stats":
		return storeStats(ctx, s)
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
		return storeCheck(ctx, s)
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
		fmt.Printf("dropped %s: %d rows, %d applied records\n", pos[1], rows, applied)
		return 0
	case "checkpoint":
		if len(pos) < 2 {
			fmt.Fprintln(os.Stderr, "checkpoint: a destination directory is required")
			return 2
		}
		start := time.Now()
		if err := s.Checkpoint(ctx, pos[1], !*noBlobs); err != nil {
			fmt.Fprintf(os.Stderr, "checkpoint: %v\n", err)
			return 1
		}
		fmt.Printf("checkpoint %s written in %s\n", pos[1], time.Since(start).Round(time.Millisecond))
		return 0
	}
	fs.Usage()
	return 2
}

func storeStats(ctx context.Context, s *store.Store) int {
	st, err := s.Index.Stats(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "stats: %v\n", err)
		return 1
	}
	var files uint64
	var bytes int64
	if err := s.Blobs.Walk(ctx, func(_ chainhash.Hash, size int64) error { files++; bytes += size; return nil }); err != nil {
		fmt.Fprintf(os.Stderr, "stats: blobs: %v\n", err)
		return 1
	}
	meta, _ := s.Index.Meta(ctx)
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	fmt.Fprintf(w, "index\t%s\n", st.Backend)
	if meta != nil {
		fmt.Fprintf(w, "network\t%s\ngenesis\t%s\ncreated\t%s\n", meta.Network, meta.Genesis, meta.Created)
	}
	fmt.Fprintf(w, "transactions\t%d (blob held %d, %d bytes; all spent and held %d)\n", st.Transactions, st.WithBlob, st.BlobBytes, st.Candidates)
	fmt.Fprintf(w, "applied\t%d\n", st.Applied)
	fmt.Fprintf(w, "blob files\t%d (%d bytes)\n", files, bytes)
	topics := make([]string, 0, len(st.Topics))
	for t := range st.Topics {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		fmt.Fprintf(w, "topic %s\t%d outputs, %d unspent\n", t, st.Topics[t].Outputs, st.Topics[t].Unspent)
	}
	return flush(w)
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
		fmt.Fprintf(w, "blob\theld=%v bytes=%d all_spent=%v\n", meta.Blob, meta.BlobBytes, meta.AllSpent)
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
		} else {
			fmt.Println(hex.EncodeToString(b))
		}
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
	fmt.Fprintf(w, "%s\t%s\tspent=%v\tscore=%d\theight=%d\tstate=%s\tspend=%s\troot=%s\tconsumed=%d\tconsumed_by=%d\tancillary=%d\n",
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

func storeCheck(ctx context.Context, s *store.Store) int {
	rep, err := s.Check(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check: %v\n", err)
		return 1
	}
	fmt.Println(rep.String())
	for _, h := range rep.MissingBlobs {
		fmt.Printf("missing blob\t%s\n", h.String())
	}
	for _, r := range rep.OrphanRows {
		fmt.Printf("orphan row\t%s\n", r)
	}
	for _, h := range rep.Unreferenced {
		fmt.Printf("unreferenced blob\t%s\n", h.String())
	}
	if !rep.OK() {
		return 1
	}
	return 0
}

func remoteCheckpoint(ctx context.Context, engineURL, name string) int {
	body, _ := json.Marshal(map[string]string{"name": name})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(engineURL, "/")+"/admin/checkpoint", bytes.NewReader(body))
	if err != nil {
		fmt.Fprintf(os.Stderr, "checkpoint: %v\n", err)
		return 2
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "checkpoint: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "checkpoint: engine answered %d: %s\n", resp.StatusCode, strings.TrimSpace(string(b)))
		return 1
	}
	var ans struct {
		Dir string `json:"dir"`
	}
	_ = json.Unmarshal(b, &ans)
	fmt.Printf("checkpoint %s written by the engine\n", ans.Dir)
	return 0
}

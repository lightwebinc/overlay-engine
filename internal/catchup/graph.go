package catchup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/util"
)

// Graph assembly refusals: the peer's answer is not what was asked for.
var (
	ErrWrongNode     = errors.New("catchup: the peer's node is not the transaction asked for")
	ErrGraphTooLarge = errors.New("catchup: the object's unproven ancestry exceeds the node bound")
)

// permanentError marks a fetch that will fail the same way next round.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func permanent(err error) error { return &permanentError{err} }

// transient is a fetch that may succeed next round: the peer did not
// answer, answered 5xx or 429, or the deadline passed. A 4xx, a node that
// does not decode or does not match, or an ancestry past the bound is not.
func transient(err error) bool {
	var p *permanentError
	if errors.As(err, &p) {
		return false
	}
	var he *util.HTTPError
	if errors.As(err, &he) {
		return he.StatusCode == http.StatusTooManyRequests || he.StatusCode >= 500
	}
	var se *json.SyntaxError
	var te *json.UnmarshalTypeError
	if errors.As(err, &se) || errors.As(err, &te) || errors.Is(err, ErrAnswerTooLarge) {
		return false
	}
	return true
}

// graph assembles one missing transaction with the ancestry SPV needs: a
// proven transaction ends a line; an unproven one has every input's source
// attached. A transaction this host holds (any topic, its blob) is taken as
// it is held, with its own ancestry; the rest is fetched from the peer as
// nodes of the root's graph.
type graph struct {
	s       *Syncer
	remote  *engine.OverlayGASPRemote
	peer    string
	root    transaction.Outpoint
	have    map[chainhash.Hash]*transaction.Transaction
	proven  *provenCache
	fetched int
}

// provenCache keeps the proven nodes one pull fetched, by txid: objects that
// spend one funding transaction (a wallet's change, a corpus) would each
// fetch it again. It keeps the node, not the transaction: every graph parses
// its own copy, since assembling a BEEF merges proofs of one block into the
// first transaction's path.
type provenCache struct {
	mu sync.Mutex
	m  map[chainhash.Hash]*gasp.Node
}

// maxProven bounds a pull's cache.
const maxProven = 10_000

func newProvenCache() *provenCache { return &provenCache{m: map[chainhash.Hash]*gasp.Node{}} }

func (c *provenCache) get(txid chainhash.Hash) *gasp.Node {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[txid]
}

func (c *provenCache) put(txid chainhash.Hash, n *gasp.Node) {
	if c == nil || len(n.Proof) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) < maxProven {
		c.m[txid] = n
	}
}

func (g *graph) resolve(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	if tx, ok := g.have[op.Txid]; ok {
		return tx, nil
	}
	if g.s.o.Held != nil {
		tx, err := g.s.o.Held(ctx, op.Txid)
		if err != nil {
			// A blob this host cannot read is fetched like one it lacks.
			g.s.o.Log.Warn("GASP: a held transaction is unreadable; fetching it from the peer", "txid", op.Txid.String(), "err", err)
		} else if tx != nil {
			g.have[op.Txid] = tx
			return tx, nil
		}
	}
	node := g.proven.get(op.Txid)
	if node == nil {
		if g.fetched >= g.s.o.MaxNodes {
			return nil, permanent(fmt.Errorf("%w (%d)", ErrGraphTooLarge, g.s.o.MaxNodes))
		}
		root := g.root
		var err error
		if node, err = g.remote.RequestNode(ctx, &root, &op, true); err != nil {
			return nil, fmt.Errorf("node %s: %w", op.String(), err)
		}
		g.fetched++
		g.s.o.Metrics.GASPNodes.WithLabelValues(g.peer).Inc()
	}
	tx, err := nodeTx(node, op)
	if err != nil {
		return nil, permanent(err)
	}
	if tx.MerklePath != nil {
		g.proven.put(op.Txid, node)
	}
	g.have[op.Txid] = tx
	if tx.MerklePath != nil {
		return tx, nil
	}
	for i, in := range tx.Inputs {
		if in.SourceTXID == nil {
			return nil, permanent(fmt.Errorf("%w: input %d of %s names no source", ErrWrongNode, i, op.Txid.String()))
		}
		src, err := g.resolve(ctx, transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex})
		if err != nil {
			return nil, err
		}
		tx.Inputs[i].SourceTransaction = src
	}
	return tx, nil
}

// nodeTx decodes a node and holds it to what was asked: the transaction
// whose txid op names, carrying output op.Index, with its proof when the
// node has one. Whether the proof is true is SPV's question.
func nodeTx(node *gasp.Node, op transaction.Outpoint) (*transaction.Transaction, error) {
	if node == nil || len(node.RawTx) == 0 {
		return nil, fmt.Errorf("%w: %s came back empty", ErrWrongNode, op.String())
	}
	tx, err := transaction.NewTransactionFromBytes(node.RawTx)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrWrongNode, op.String(), err)
	}
	if !tx.TxID().Equal(op.Txid) {
		return nil, fmt.Errorf("%w: asked %s, got %s", ErrWrongNode, op.Txid.String(), tx.TxID().String())
	}
	if int(op.Index) >= len(tx.Outputs) {
		return nil, fmt.Errorf("%w: %s has no output %d", ErrWrongNode, op.Txid.String(), op.Index)
	}
	if len(node.Proof) > 0 {
		mp, err := transaction.NewMerklePathFromBinary(node.Proof)
		if err != nil {
			return nil, fmt.Errorf("%w: proof of %s: %w", ErrWrongNode, op.Txid.String(), err)
		}
		tx.MerklePath = mp
	}
	return tx, nil
}

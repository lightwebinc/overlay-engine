package hostevidence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/hoststamp"
)

// reclaimMargin is how long after a closed sheet's last carrier ends its
// used stamps come back (hoststamp.Config.ReclaimMargin).
const reclaimMargin = hoststamp.DefaultReclaimMargin

// Reclaim is how the coin of closed sheets is coming back to the pool, read
// from hoststamp's record: in /hostEvidence and the gauges.
type Reclaim struct {
	// InFlight is a reclaim sent and not yet seen mined, of InFlightSats.
	InFlight     bool   `json:"inFlight"`
	InFlightSats uint64 `json:"inFlightSats"`
	// WaitingSats are closed sheets' stamps not back and in no reclaim;
	// the used ones of them free at NextFree at the earliest (unused ones
	// are due at once).
	WaitingSats uint64     `json:"waitingSats"`
	NextFree    *time.Time `json:"nextFree,omitempty"`
	// ReclaimedSats came back to the pool, for the sheets still recorded;
	// AbandonedSats are given up (refused, or spent by another transaction).
	ReclaimedSats uint64 `json:"reclaimedSats"`
	AbandonedSats uint64 `json:"abandonedSats"`
	// FreeUnknown is a waiting sheet with no recorded free time.
	FreeUnknown bool `json:"freeUnknown,omitempty"`

	// unused are the unused stamps of every sheet, closed or not, not
	// back, given up or in a reclaim: what a retirement returns at once.
	unused uint64
}

// backAtMost bounds the coin a retirement can put in the pool.
func (r Reclaim) backAtMost() uint64 { return r.unused + r.InFlightSats + r.WaitingSats }

// stampState is the part of hoststamp's record (state.go, bcommon v0.66.0)
// the reclaim status is read from. Read only, never written.
type stampState struct {
	Cur     *funding.Tree    `json:"current"`
	Trees   []funding.Tree   `json:"trees"`
	Retired map[string]int64 `json:"retired"`
	FreeAt  map[string]int64 `json:"freeAt"`
	Reclaim *struct {
		Parts []struct {
			Sheet string `json:"sheet"`
			Part  uint8  `json:"part"`
		} `json:"parts"`
		Sats uint64 `json:"sats"`
	} `json:"reclaim"`
	Reclaimed map[string]uint8    `json:"reclaimed"`
	Excluded  map[string][]uint32 `json:"excluded"`
	Abandoned map[string]uint8    `json:"abandoned"`
}

// The parts of a sheet, as hoststamp records them.
const (
	partUnused uint8 = 1
	partUsed   uint8 = 2
)

// reclaimStatus reads the reclaim status from the home's record; a home
// with no record has none.
func reclaimStatus(home string) (Reclaim, error) {
	var out Reclaim
	raw, err := os.ReadFile(filepath.Join(home, stateFile)) //nolint:gosec // the home
	if errors.Is(err, os.ErrNotExist) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	var st stampState
	if err := json.Unmarshal(raw, &st); err != nil {
		return out, fmt.Errorf("%s: %w", stateFile, err)
	}
	sheets := slices.Clone(st.Trees)
	if st.Cur != nil {
		if i := slices.IndexFunc(sheets, func(t funding.Tree) bool { return t.Txid == st.Cur.Txid }); i >= 0 {
			sheets[i] = *st.Cur
		} else {
			sheets = append(sheets, *st.Cur)
		}
	}
	inReclaim := func(sheet string, part uint8) bool {
		if st.Reclaim == nil {
			return false
		}
		for _, p := range st.Reclaim.Parts {
			if p.Sheet == sheet && p.Part&part != 0 {
				return true
			}
		}
		return false
	}
	if st.Reclaim != nil {
		out.InFlight, out.InFlightSats = true, st.Reclaim.Sats
	}
	for _, t := range sheets {
		if t.Count == 0 {
			continue
		}
		used := min(t.Next, t.Count)
		// value of the stamps [from, to) not excluded
		value := func(from, to uint32) uint64 {
			n := uint64(to - from)
			for _, v := range st.Excluded[t.Txid] {
				if v >= from && v < to {
					n--
				}
			}
			return n * t.Sats
		}
		parts := []struct {
			part     uint8
			from, to uint32
		}{{partUnused, used, t.Count}, {partUsed, 0, used}}
		_, retired := st.Retired[t.Txid]
		closed := retired || t.Next >= t.Count
		for _, p := range parts {
			if p.from == p.to {
				continue
			}
			switch {
			case st.Reclaimed[t.Txid]&p.part != 0:
				out.ReclaimedSats += value(p.from, p.to)
			case st.Abandoned[t.Txid]&p.part != 0:
				out.AbandonedSats += uint64(p.to-p.from) * t.Sats
			case inReclaim(t.Txid, p.part):
			case p.part == partUnused && !closed:
				out.unused += value(p.from, p.to)
			case closed:
				out.WaitingSats += value(p.from, p.to)
				if p.part == partUsed {
					f, ok := st.FreeAt[t.Txid]
					if !ok {
						out.FreeUnknown = true
						break
					}
					at := time.Unix(f, 0).Add(reclaimMargin)
					if out.NextFree == nil || at.Before(*out.NextFree) {
						out.NextFree = &at
					}
				}
			}
			// Excluded stamps of a part not given up whole are lost too.
			if st.Abandoned[t.Txid]&p.part == 0 {
				out.AbandonedSats += uint64(p.to-p.from)*t.Sats - value(p.from, p.to)
			}
		}
	}
	return out, nil
}

// retireAll closes every sheet of a stopped home and takes back the coin
// that can come back now, before a withdrawal pays out the pool. It says
// what came back, what is in flight and what still waits, with when.
func retireAll(ctx context.Context, host *hoststamp.Host, out io.Writer) (hoststamp.Retirement, error) {
	r, err := host.RetireAll(ctx)
	if err != nil {
		return r, fmt.Errorf("withdraw: retiring the sheets of host stamps: %w", err)
	}
	say(out, "sheets of host stamps retired: %d", r.Closed)
	if r.Back > 0 {
		say(out, "stamps reclaimed into the pool: %d sat (%d reclaim(s))", r.Back, len(r.Reclaims))
	}
	for _, id := range r.Reclaims {
		say(out, "  reclaim %s", id)
	}
	if r.InFlight != "" {
		say(out, "a reclaim of %d sat is sent and not yet mined: %s; run withdraw again once it has mined", r.InFlightSats, r.InFlight)
	}
	for _, w := range r.Waiting {
		// No recorded free time reads as the epoch plus the margin.
		if w.At.Unix() <= int64(reclaimMargin/time.Second) {
			say(out, "used stamps of sheet %s, %d sat, come back at a time not recorded: run withdraw again later", w.Sheet, w.Sats)
			continue
		}
		say(out, "used stamps of sheet %s, %d sat, come back after %s: run withdraw again then", w.Sheet, w.Sats, w.At.UTC().Format(time.RFC3339))
	}
	for _, id := range r.Unsettled {
		say(out, "sheet %s, signed earlier, is not settled: its coin is in neither the pool nor a sheet", id)
	}
	return r, nil
}

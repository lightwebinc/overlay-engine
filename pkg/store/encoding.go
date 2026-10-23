package store

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// Record value encoding (Pebble value; SQLite packs only the lists):
//
//	u64 score | u8 spent | [32 spendTxid if spent] | u32 height | u64 idx |
//	u8 state | u8 hasRoot | [32 root] | u16 n | n*36 consumed |
//	u16 n | n*36 consumedBy | u16 n | n*32 ancillary
//
// Big-endian throughout, so an encoded integer sorts as a number in a key.

var errShort = errors.New("store: short record value")

func encodeRecord(r *Record) []byte {
	v := make([]byte, 0, 64+36*(len(r.OutputsConsumed)+len(r.ConsumedBy))+32*len(r.AncillaryTxids))
	v = binary.BigEndian.AppendUint64(v, r.Score)
	if r.Spent {
		v = append(v, 1)
		var st chainhash.Hash
		if r.SpendTxid != nil {
			st = *r.SpendTxid
		}
		v = append(v, st[:]...)
	} else {
		v = append(v, 0)
	}
	v = binary.BigEndian.AppendUint32(v, r.BlockHeight)
	v = binary.BigEndian.AppendUint64(v, r.BlockIdx)
	v = append(v, r.MerkleState)
	if r.MerkleRoot != nil {
		v = append(v, 1)
		v = append(v, r.MerkleRoot[:]...)
	} else {
		v = append(v, 0)
	}
	v = appendOutpoints(v, r.OutputsConsumed)
	v = appendOutpoints(v, r.ConsumedBy)
	v = appendHashes(v, r.AncillaryTxids)
	return v
}

func decodeRecord(v []byte, r *Record) error {
	if len(v) < 8+1 {
		return errShort
	}
	r.Score = binary.BigEndian.Uint64(v)
	v = v[8:]
	r.Spent = v[0] == 1
	v = v[1:]
	if r.Spent {
		if len(v) < 32 {
			return errShort
		}
		var st chainhash.Hash
		copy(st[:], v[:32])
		r.SpendTxid = &st
		v = v[32:]
	}
	if len(v) < 4+8+1+1 {
		return errShort
	}
	r.BlockHeight = binary.BigEndian.Uint32(v)
	r.BlockIdx = binary.BigEndian.Uint64(v[4:])
	r.MerkleState = v[12]
	hasRoot := v[13] == 1
	v = v[14:]
	if hasRoot {
		if len(v) < 32 {
			return errShort
		}
		var root chainhash.Hash
		copy(root[:], v[:32])
		r.MerkleRoot = &root
		v = v[32:]
	}
	var err error
	if r.OutputsConsumed, v, err = readOutpoints(v); err != nil {
		return err
	}
	if r.ConsumedBy, v, err = readOutpoints(v); err != nil {
		return err
	}
	if r.AncillaryTxids, _, err = readHashes(v); err != nil {
		return err
	}
	return nil
}

func appendOutpoints(v []byte, ops []transaction.Outpoint) []byte {
	v = binary.BigEndian.AppendUint16(v, uint16(len(ops))) //nolint:gosec // bounded by u16 in encode callers
	for _, op := range ops {
		v = append(v, op.Txid[:]...)
		v = binary.BigEndian.AppendUint32(v, op.Index)
	}
	return v
}

func readOutpoints(v []byte) ([]transaction.Outpoint, []byte, error) {
	if len(v) < 2 {
		return nil, nil, errShort
	}
	n := int(binary.BigEndian.Uint16(v))
	v = v[2:]
	if len(v) < n*36 {
		return nil, nil, errShort
	}
	if n == 0 {
		return nil, v, nil
	}
	out := make([]transaction.Outpoint, n)
	for i := range out {
		copy(out[i].Txid[:], v[:32])
		out[i].Index = binary.BigEndian.Uint32(v[32:])
		v = v[36:]
	}
	return out, v, nil
}

func appendHashes(v []byte, hs []chainhash.Hash) []byte {
	v = binary.BigEndian.AppendUint16(v, uint16(len(hs))) //nolint:gosec // bounded by u16 in encode callers
	for _, h := range hs {
		v = append(v, h[:]...)
	}
	return v
}

func readHashes(v []byte) ([]chainhash.Hash, []byte, error) {
	if len(v) < 2 {
		return nil, nil, errShort
	}
	n := int(binary.BigEndian.Uint16(v))
	v = v[2:]
	if len(v) < n*32 {
		return nil, nil, errShort
	}
	if n == 0 {
		return nil, v, nil
	}
	out := make([]chainhash.Hash, n)
	for i := range out {
		copy(out[i][:], v[:32])
		v = v[32:]
	}
	return out, v, nil
}

// packOutpoints / packHashes are the SQLite column forms (no count prefix).
func packOutpoints(ops []transaction.Outpoint) []byte {
	if len(ops) == 0 {
		return nil
	}
	v := make([]byte, 0, 36*len(ops))
	for _, op := range ops {
		v = append(v, op.Txid[:]...)
		v = binary.BigEndian.AppendUint32(v, op.Index)
	}
	return v
}

func unpackOutpoints(v []byte) ([]transaction.Outpoint, error) {
	if len(v)%36 != 0 {
		return nil, fmt.Errorf("store: outpoint list of %d bytes", len(v))
	}
	if len(v) == 0 {
		return nil, nil
	}
	out := make([]transaction.Outpoint, len(v)/36)
	for i := range out {
		copy(out[i].Txid[:], v[:32])
		out[i].Index = binary.BigEndian.Uint32(v[32:])
		v = v[36:]
	}
	return out, nil
}

func packHashes(hs []chainhash.Hash) []byte {
	if len(hs) == 0 {
		return nil
	}
	v := make([]byte, 0, 32*len(hs))
	for _, h := range hs {
		v = append(v, h[:]...)
	}
	return v
}

func unpackHashes(v []byte) ([]chainhash.Hash, error) {
	if len(v)%32 != 0 {
		return nil, fmt.Errorf("store: hash list of %d bytes", len(v))
	}
	if len(v) == 0 {
		return nil, nil
	}
	out := make([]chainhash.Hash, len(v)/32)
	for i := range out {
		copy(out[i][:], v[:32])
		v = v[32:]
	}
	return out, nil
}

// validTopic refuses a topic the key encoding cannot carry.
func validTopic(topic string) error {
	if topic == "" {
		return errors.New("store: empty topic")
	}
	for i := 0; i < len(topic); i++ {
		if topic[i] == 0 {
			return errors.New("store: topic contains a NUL byte")
		}
	}
	if len(topic) > 255 {
		return errors.New("store: topic longer than 255 bytes")
	}
	return nil
}

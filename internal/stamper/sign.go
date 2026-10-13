package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
)

// ErrForbidden is returned when the batch belongs to a registry other than the
// one that asked for stamps.
var ErrForbidden = errors.New("stamper: batch belongs to another registry")

// errNoKeySource is returned when StampMany is called on a Service built with a
// nil Options.Keys.
var errNoKeySource = errors.New("stamper: no key source")

// KeySource yields the signer for a registry's feed key. The caller must not
// retain the returned signer beyond the call.
type KeySource interface {
	SignerFor(ctx context.Context, registryID int64) (crypto.Signer, error)
}

// indexBytes encodes a reservation the way Bee's indexToBytes does: the bucket
// as uint32 big-endian, then the within-bucket index as uint32 big-endian.
func indexBytes(bucket, index uint32) []byte {
	buf := make([]byte, postage.IndexSize)
	binary.BigEndian.PutUint32(buf, bucket)
	binary.BigEndian.PutUint32(buf[4:], index)
	return buf
}

// nextTS returns an 8-byte big-endian, strictly increasing nanosecond timestamp
// shared across all batches. A clock that steps backwards across a process
// restart can still yield a timestamp earlier than a previously issued one;
// that is accepted, because timestamps only order stamps of the same chunk.
func (s *Service) nextTS() []byte {
	s.tsMu.Lock()
	defer s.tsMu.Unlock()
	now := s.now().UnixNano()
	if now <= s.lastTS {
		now = s.lastTS + 1
	}
	s.lastTS = now
	buf := make([]byte, postage.IndexSize)
	binary.BigEndian.PutUint64(buf, uint64(now))
	return buf
}

// StampMany reserves items for batchID and returns one 113-byte stamp per item,
// in order. The batch must be owned by registryID. Reservations are durable
// before any stamp is signed, so a signing failure leaves the slots burned and a
// retry reuses the same indexes with fresh timestamps.
func (s *Service) StampMany(ctx context.Context, registryID int64, batchID [32]byte, items []Item) ([][]byte, error) {
	if len(items) > MaxItemsPerRequest {
		return nil, ErrTooManyItems
	}

	// Ownership: one indexed read, outside any transaction. registry_id cannot
	// change after creation (the schema triggers freeze it), so there is no race
	// between this check and Reserve.
	var owner int64
	err := s.db.QueryRowContext(ctx,
		`select registry_id from stamp_batches where batch_id = ?`, batchID[:]).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrBatchUnknown
	}
	if err != nil {
		return nil, err
	}
	if owner != registryID {
		return nil, ErrForbidden
	}

	if len(items) == 0 {
		return [][]byte{}, nil
	}

	if s.keys == nil {
		return nil, errNoKeySource
	}
	// The signer is fetched once per call, after the ownership check and before
	// Reserve, so a key problem burns no slot. It is never stored on the Service
	// and not retained beyond this call.
	signer, err := s.keys.SignerFor(ctx, registryID)
	if err != nil {
		return nil, fmt.Errorf("stamper: key source: %w", err)
	}

	res, err := s.Reserve(ctx, batchID, items)
	if err != nil {
		return nil, err
	}

	// Sign everything before assembling (and returning) any stamp: a single
	// failure or a cancelled context yields no stamps, and the slots already
	// committed stay burned.
	stamps := make([][]byte, len(res))
	for i, r := range res {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		idx := indexBytes(r.Bucket, r.Index)
		ts := s.nextTS()
		digest, err := postage.ToSignDigest(r.Addr[:], batchID[:], idx, ts)
		if err != nil {
			return nil, fmt.Errorf("stamper: sign digest: %w", err)
		}
		sig, err := signer.Sign(digest)
		if err != nil {
			return nil, fmt.Errorf("stamper: sign: %w", err)
		}
		raw, err := postage.NewStamp(batchID[:], idx, ts, sig).MarshalBinary()
		if err != nil {
			return nil, fmt.Errorf("stamper: marshal stamp: %w", err)
		}
		stamps[i] = raw
	}
	return stamps, nil
}

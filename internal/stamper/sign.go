package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
)

// ErrForbidden is returned when the batch belongs to a registry other than the
// one that asked for stamps.
var ErrForbidden = errors.New("stamper: batch belongs to another registry")

// errNoKeySource is returned when StampMany is called on a Service built with a
// nil Options.Keys.
var errNoKeySource = errors.New("stamper: no key source")

// errTimestampRange is returned when no strictly increasing nanosecond
// timestamp can be produced: the clock is at or before the Unix epoch
// (UnixNano <= 0), or lastTS is at the int64 maximum so lastTS+1 would wrap.
var errTimestampRange = errors.New("stamper: timestamp out of range")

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

// nextTS returns the next strictly increasing nanosecond timestamp shared
// across all batches. The persisted high-water mark (stamp_clock) is loaded
// once, under tsMu, before the first timestamp and seeds lastTS, so a clock
// that steps backwards across a process restart cannot yield a timestamp
// earlier than one already issued. That closes the former limitation where Bee
// keeps the higher stamp per slot and rejects an equal or lower replacement, so
// re-stamping a chunk after such a restart could fail until the clock caught
// up: the persisted mark now fixes it. A clock reading at or before the Unix
// epoch, or lastTS at the int64 maximum, has no valid successor: then nextTS
// returns errTimestampRange and leaves lastTS unchanged, never wrapping or
// going backwards. A failure to read the persisted mark is returned and
// retried on the next call.
//
// Limit: the mark lives in this database. A database restored from an older
// backup carries an older mark, while Bee may already hold newer stamps, so
// after such a restore the guarantee holds only once the clock has passed the
// newest timestamp ever issued.
func (s *Service) nextTS(ctx context.Context) (int64, error) {
	s.tsMu.Lock()
	defer s.tsMu.Unlock()
	if err := s.loadClock(ctx); err != nil {
		return 0, err
	}
	now := s.now().UnixNano()
	if now < 1 {
		return 0, errTimestampRange
	}
	if now <= s.lastTS {
		if s.lastTS == math.MaxInt64 {
			return 0, errTimestampRange
		}
		now = s.lastTS + 1
	}
	s.lastTS = now
	return now, nil
}

// loadClock seeds lastTS from the persisted high-water mark exactly once. The
// caller holds tsMu. A missing row means no mark has ever been written (0). A
// read error is returned WITHOUT caching success, so the next call retries the
// load rather than silently starting from zero.
func (s *Service) loadClock(ctx context.Context) error {
	if s.clockLoaded {
		return nil
	}
	var hw int64
	var err error
	if s.clockLoadHook != nil {
		err = s.clockLoadHook()
	} else {
		err = s.db.QueryRowContext(ctx, `select high_water from stamp_clock where id = 1`).Scan(&hw)
	}
	if errors.Is(err, sql.ErrNoRows) {
		hw = 0
	} else if err != nil {
		return fmt.Errorf("stamper: load clock high-water mark: %w", err)
	}
	if hw > s.lastTS {
		s.lastTS = hw
	}
	s.clockLoaded = true
	return nil
}

// RaiseClockFloor seeds the persisted timestamp high-water mark from the stored
// value and raises it to at least the current wall clock. It is the startup
// counterpart of nextTS: called once before listeners accept traffic, it closes
// the ordinary restart or backwards-clock window in which the process could
// otherwise issue a stamp at or below one a peer already holds. The mark is
// never lowered: when the stored or in-memory mark is already at or above now,
// nothing is written. tsMu is taken under the WriteGate, matching reserveCore's
// lock order, so the raise serialises with reservation timestamps. A
// cancellation is returned before any write.
//
// A clock that cannot seed a valid successor fails closed with errTimestampRange
// before any write: now below 1 (at or before the Unix epoch, or a wrapped
// negative UnixNano), now exactly math.MaxInt64 (lastTS+1 would wrap), or a
// stored/in-memory mark already at math.MaxInt64. Readiness must not report a
// floor from which the first StampMany could not produce a timestamp, so the
// impossible stored mark is rejected here even though it would otherwise be
// treated as "already at or above now".
func (s *Service) RaiseClockFloor(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.writeGate != nil {
		s.writeGate.Lock()
		defer s.writeGate.Unlock()
	}
	s.tsMu.Lock()
	defer s.tsMu.Unlock()
	if err := s.loadClock(ctx); err != nil {
		return err
	}
	now := s.now().UnixNano()
	if now < 1 || now == math.MaxInt64 || s.lastTS == math.MaxInt64 {
		return errTimestampRange
	}
	if now <= s.lastTS {
		return nil
	}
	if err := s.persistClock(ctx, now); err != nil {
		return err
	}
	s.lastTS = now
	return nil
}

// timestampBytes renders a UnixNano timestamp as the 8-byte big-endian form the
// stamp digest and the serialised stamp use.
func timestampBytes(ts int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(ts))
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
	// The signer is fetched once per call, after the ownership check and BEFORE
	// reserveStamped, so a key-source failure burns no slot. The cost of this
	// ordering is that an expired or bucket-full request still fetches a signer.
	// It is never stored on the Service and not retained beyond this call.
	signer, err := s.keys.SignerFor(ctx, registryID)
	if err != nil {
		return nil, fmt.Errorf("stamper: key source: %w", err)
	}

	// reserveStamped commits the slots and allocates one timestamp per
	// reservation under the per-batch mutex, after the commit, so concurrent
	// calls on the same batch observe timestamps in commit order.
	res, timestamps, err := s.reserveStamped(ctx, batchID, items)
	if err != nil {
		if errors.Is(err, errTimestampRange) {
			// No timestamp could be produced after the commit: the slots stay
			// burned and a retry reuses the same indexes.
			return nil, fmt.Errorf("stamper: stamp timestamp: %w", err)
		}
		return nil, err
	}

	// Sign everything before assembling (and returning) any stamp: ctx is
	// checked before each signature, so a cancellation stops the loop before the
	// next sign. A cancel that arrives during the FINAL signature may still
	// return the complete set. The slots already committed stay burned.
	stamps := make([][]byte, len(res))
	for i, r := range res {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		idx := indexBytes(r.Bucket, r.Index)
		ts := timestampBytes(timestamps[i])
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

// Package docstore reads (and later writes) documents, files and Swarm
// sequence feeds over a chunkstore.Store, using Bee's chunk primitives only —
// no Bee node HTTP API is involved.
//
// payload.go implements the legacy-by-reference feed payload codec: an update
// points at an immutable content reference plus the wall-clock timestamp of the
// update. The payload that feeds.Putter wraps in the single-owner chunk is
//
//	timestamp(8, big-endian) || ref(32)
//
// which Bee stores as the CAC data
//
//	span(8, little-endian, = 40) || timestamp(8, big-endian) || ref(32)
//
// i.e. 48 bytes total, exactly what feeds.GetWrappedChunk/legacyPayload accept
// (isV1Length is 48 or 80; only the 48-byte unencrypted form is read here). The
// legacy in-node updater wrote a different 32-byte-only payload with no
// timestamp; that form is deliberately not accepted.
package docstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// ErrMalformedFeed is the data-free outcome for a feed update chunk whose
// wrapped payload is not exactly the 48-byte legacy form (span + timestamp +
// 32-byte reference), and for a chunk that does not belong to the requested
// feed. Callers fail closed rather than interpreting arbitrary bytes as a
// reference.
var ErrMalformedFeed = errors.New("docstore: malformed feed payload")

// ErrFeedOwnerMismatch is the specific malformed-feed outcome for a chunk that
// is well-formed but is not the requested feed's update (the recovered SOC
// owner/id does not produce the requested update address). It wraps
// ErrMalformedFeed so callers may match either sentinel.
var ErrFeedOwnerMismatch = fmt.Errorf("docstore: feed update does not match the requested feed: %w", ErrMalformedFeed)

const (
	// payloadSize is the legacy payload: timestamp(8) || ref(32).
	payloadSize = 8 + swarm.HashSize
	// wrappedPayloadSize is the wrapped CAC data: span(8) || payloadSize.
	wrappedPayloadSize = swarm.SpanSize + payloadSize
)

// BuildPayload returns the 40-byte legacy feed payload (big-endian timestamp
// followed by the 32-byte reference) that feeds.Putter wraps in a
// content-addressed chunk, adding the 8-byte span.
//
// ts is a non-negative Unix time, in seconds or nanoseconds depending on the
// caller; it is written as an unsigned 64-bit big-endian value. A negative
// timestamp cannot be represented faithfully and is rejected with
// ErrMalformedFeed rather than silently wrapped.
func BuildPayload(ts int64, ref swarm.Address) ([]byte, error) {
	if ts < 0 {
		return nil, fmt.Errorf("docstore: feed payload timestamp must be non-negative: %w", ErrMalformedFeed)
	}
	p := make([]byte, payloadSize)
	binary.BigEndian.PutUint64(p[:8], uint64(ts))
	copy(p[8:], ref.Bytes())
	return p, nil
}

// ParsePayload strictly decodes the wrapped (CAC) data of a feed update chunk.
// Only the 48-byte unencrypted legacy form — an 8-byte little-endian span equal
// to 40, an 8-byte big-endian timestamp, and a 32-byte reference — is accepted.
// The 80-byte encrypted form and every other length, as well as a 48-byte chunk
// whose span is not 40, are ErrMalformedFeed. A timestamp whose unsigned value
// exceeds math.MaxInt64 does not fit int64 and is rejected rather than
// silently wrapping negative.
func ParsePayload(wrapped swarm.Chunk) (int64, swarm.Address, error) {
	if wrapped == nil {
		return 0, swarm.ZeroAddress, ErrMalformedFeed
	}
	data := wrapped.Data()
	if len(data) != wrappedPayloadSize {
		return 0, swarm.ZeroAddress, ErrMalformedFeed
	}
	if binary.LittleEndian.Uint64(data[:swarm.SpanSize]) != payloadSize {
		return 0, swarm.ZeroAddress, ErrMalformedFeed
	}
	raw := binary.BigEndian.Uint64(data[swarm.SpanSize : swarm.SpanSize+8])
	if raw > math.MaxInt64 {
		return 0, swarm.ZeroAddress, ErrMalformedFeed
	}
	ts := int64(raw)
	ref := swarm.NewAddress(append([]byte(nil), data[swarm.SpanSize+8:]...))
	return ts, ref, nil
}

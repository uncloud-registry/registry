package docstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

func testRef(fill byte) swarm.Address {
	b := make([]byte, swarm.HashSize)
	for i := range b {
		b[i] = fill
	}
	return swarm.NewAddress(b)
}

func TestBuildPayloadLayout(t *testing.T) {
	ts := int64(0x0102030405060708)
	ref := testRef(0xAB)

	p, err := BuildPayload(ts, ref)
	if err != nil {
		t.Fatalf("BuildPayload: %v", err)
	}

	if len(p) != 40 {
		t.Fatalf("payload length = %d, want 40", len(p))
	}
	if got := int64(binary.BigEndian.Uint64(p[:8])); got != ts {
		t.Fatalf("timestamp = %#x, want %#x", got, ts)
	}
	if !bytes.Equal(p[8:], ref.Bytes()) {
		t.Fatalf("ref = %x, want %x", p[8:], ref.Bytes())
	}
}

func TestBuildPayloadRejectsNegativeTimestamp(t *testing.T) {
	if _, err := BuildPayload(-1, testRef(0x01)); !errors.Is(err, ErrMalformedFeed) {
		t.Fatalf("err = %v, want ErrMalformedFeed", err)
	}
}

func TestParsePayloadRoundTrip(t *testing.T) {
	ts := int64(1234567890)
	ref := testRef(0x5C)

	payload, err := BuildPayload(ts, ref)
	if err != nil {
		t.Fatalf("BuildPayload: %v", err)
	}
	wrapped, err := cac.New(payload)
	if err != nil {
		t.Fatalf("cac.New: %v", err)
	}
	if len(wrapped.Data()) != 48 {
		t.Fatalf("wrapped data length = %d, want 48", len(wrapped.Data()))
	}

	gotTS, gotRef, err := ParsePayload(wrapped)
	if err != nil {
		t.Fatalf("ParsePayload: %v", err)
	}
	if gotTS != ts {
		t.Fatalf("timestamp = %d, want %d", gotTS, ts)
	}
	if !gotRef.Equal(ref) {
		t.Fatalf("ref = %s, want %s", gotRef, ref)
	}
}

func TestParsePayloadRejectsNonLegacyLengths(t *testing.T) {
	// Payload lengths that produce wrapped CAC data != 48 bytes: the 32-byte
	// old form, 47/49 boundary cases, the 80-byte encrypted wrapped form
	// (72-byte payload) and the task's 80-byte payload case.
	for _, payloadLen := range []int{0, 1, 32, 47, 49, 72, 80, 128} {
		wrapped, err := cac.New(make([]byte, payloadLen))
		if err != nil {
			t.Fatalf("cac.New(%d): %v", payloadLen, err)
		}
		if _, _, err := ParsePayload(wrapped); !errors.Is(err, ErrMalformedFeed) {
			t.Fatalf("payload length %d: err = %v, want ErrMalformedFeed", payloadLen, err)
		}
	}
}

func TestParsePayloadRejectsWrongSpan(t *testing.T) {
	// A 48-byte chunk whose span does not equal the 40-byte payload size is
	// rejected even though the length alone would pass.
	data := make([]byte, 48)
	binary.LittleEndian.PutUint64(data[:8], 39)
	wrapped := swarm.NewChunk(swarm.NewAddress(bytes.Repeat([]byte{0x01}, swarm.HashSize)), data)
	if _, _, err := ParsePayload(wrapped); !errors.Is(err, ErrMalformedFeed) {
		t.Fatalf("err = %v, want ErrMalformedFeed", err)
	}
}

func TestParsePayloadRejectsTimestampOverflow(t *testing.T) {
	// A timestamp whose unsigned value exceeds math.MaxInt64 cannot round-trip
	// through int64 without going negative, so it is rejected.
	data := make([]byte, 48)
	binary.LittleEndian.PutUint64(data[:8], 40)
	binary.BigEndian.PutUint64(data[8:16], math.MaxUint64)
	wrapped := swarm.NewChunk(swarm.NewAddress(bytes.Repeat([]byte{0x02}, swarm.HashSize)), data)
	if _, _, err := ParsePayload(wrapped); !errors.Is(err, ErrMalformedFeed) {
		t.Fatalf("err = %v, want ErrMalformedFeed", err)
	}
}

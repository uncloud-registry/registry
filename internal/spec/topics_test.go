package spec

import (
	"encoding/hex"
	"strings"
	"testing"
)

func TestSnapshotFeedRefDeterministic(t *testing.T) {
	t.Parallel()

	var batch [32]byte
	for i := range batch {
		batch[i] = byte(i + 1)
	}
	batchHex := hex.EncodeToString(batch[:])

	got := SnapshotFeedRef("0xAbCdEf", batch)
	want := TopicFeedRef("0xAbCdEf", "registry::"+batchHex+"::snapshot")
	if got != want {
		t.Fatalf("SnapshotFeedRef = %q, want %q", got, want)
	}
	if got != SnapshotFeedRef("0xAbCdEf", batch) {
		t.Fatal("SnapshotFeedRef is not deterministic")
	}
	if !strings.HasPrefix(got, "feed://") {
		t.Fatalf("not a feed ref: %q", got)
	}
}

func TestSnapshotFeedRefOwnerNormalization(t *testing.T) {
	t.Parallel()

	var batch [32]byte
	batch[0] = 0xAB
	canonical := SnapshotFeedRef("abcdef", batch)
	for _, owner := range []string{"0xABCDEF", "  ABCDEF  ", "0xabcdef"} {
		if got := SnapshotFeedRef(owner, batch); got != canonical {
			t.Fatalf("SnapshotFeedRef(%q) = %q, want %q", owner, got, canonical)
		}
	}
}

func TestSnapshotFeedRefDistinctBatches(t *testing.T) {
	t.Parallel()

	var a, b [32]byte
	a[0], b[0] = 1, 2
	if SnapshotFeedRef("abcdef", a) == SnapshotFeedRef("abcdef", b) {
		t.Fatal("distinct batches must give distinct snapshot feeds")
	}
}

func TestSnapshotFeedRefStableLowercase(t *testing.T) {
	t.Parallel()

	var batchHex [32]byte
	for i := range batchHex {
		batchHex[i] = 0xFF
	}
	got := SnapshotFeedRef("ABCDEF", batchHex)
	if strings.ToLower(got) != got {
		t.Fatalf("snapshot feed ref must be lowercase: %q", got)
	}
	want := TopicFeedRef("abcdef", "registry::"+strings.Repeat("ff", 32)+"::snapshot")
	if got != want {
		t.Fatalf("SnapshotFeedRef = %q, want %q", got, want)
	}
}

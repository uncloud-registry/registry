package docstore

import (
	"errors"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/publish"
)

// TestParseCanonicalFeedAgreesWithPublish is the migration guard: docstore's
// local parser (which drops the internal/publish dependency) must classify and
// split exactly the same strings as publish.ParseCanonicalFeed.
func TestParseCanonicalFeedAgreesWithPublish(t *testing.T) {
	const owner = "0123456789abcdef0123456789abcdef01234567"                         // 40 lowercase hex
	const topic = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" // 64 lowercase hex

	good := []string{
		"feed://" + owner + "/" + topic,
	}
	bad := []string{
		"",
		"feed://",
		"nope",
		"feed://" + owner,
		"feed://" + owner + "/",
		"feed://" + owner + "/" + topic + "/",
		"feed://" + owner + "/" + topic + "/extra",
		"xeed://" + owner + "/" + topic,
		"feed:" + owner + "/" + topic,
		"feed://" + strings.Repeat("A", 40) + "/" + topic,
		"feed://" + owner + "/" + strings.ToUpper(topic),
		"feed://" + owner[:39] + "/" + topic,
		"feed://" + owner + "0/" + topic,
		"feed://" + owner + "/" + topic[:63],
		"feed://" + owner + "/" + topic + "0",
		"feed://" + owner + "/" + topic + "?x=1",
		"feed://" + owner + "/" + topic + "#frag",
		" feed://" + owner + "/" + topic,
		"feed://" + owner + "/" + topic + "\n",
		"feed://" + owner + "/ " + topic,
	}

	for _, s := range good {
		gotOwner, gotTopic, err := parseCanonicalFeed(s)
		if err != nil {
			t.Fatalf("good %q: local parser err = %v, want nil", s, err)
		}
		wantOwner, wantTopic, err := publish.ParseCanonicalFeed(s)
		if err != nil {
			t.Fatalf("good %q: publish err = %v, want nil", s, err)
		}
		if gotOwner != wantOwner || gotTopic != wantTopic {
			t.Fatalf("good %q: local = (%q, %q), publish = (%q, %q)", s, gotOwner, gotTopic, wantOwner, wantTopic)
		}
	}

	for _, s := range bad {
		_, _, localErr := parseCanonicalFeed(s)
		_, _, pubErr := publish.ParseCanonicalFeed(s)
		if (localErr == nil) != (pubErr == nil) {
			t.Fatalf("bad %q: local err = %v, publish err = %v (must agree)", s, localErr, pubErr)
		}
		if localErr != nil && !errors.Is(localErr, ErrNotCanonicalFeed) {
			t.Fatalf("bad %q: local err = %v, want ErrNotCanonicalFeed", s, localErr)
		}
	}
}

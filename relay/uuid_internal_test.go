//go:build !functional && !integration

package relay

import (
	"regexp"
	"testing"
	"time"
)

// Fixed values of the test: a time and the first 13 characters of its id.
const (
	testUnixMilli = 1766300000000 // 0x19b3faf1f00
	testTimeText  = "019b3faf-1f00"
)

// uuidV7Text matches the text form of a UUID version 7 with the RFC 9562
// variant (RFC 9562 sections 4 and 5.7).
var uuidV7Text = regexp.MustCompile(
	`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`,
)

// A connection id is a UUID version 7 whose first 48 bits are the Unix
// time in milliseconds, so a later id sorts later (ADR 0030 section 1).
func TestNewUUIDv7(t *testing.T) {
	t.Parallel()

	earlier := time.UnixMilli(testUnixMilli)
	first := newUUIDv7(earlier)
	second := newUUIDv7(earlier.Add(time.Millisecond))

	for _, id := range []string{first, second} {
		if !uuidV7Text.MatchString(id) {
			t.Errorf("newUUIDv7() = %q, want a UUID version 7", id)
		}
	}

	if first[:len(testTimeText)] != testTimeText {
		t.Errorf("time bits of %q, want %s", first, testTimeText)
	}

	if second <= first {
		t.Errorf("%q made later does not sort after %q", second, first)
	}

	if newUUIDv7(earlier) == first {
		t.Error("two ids of the same millisecond are equal")
	}
}

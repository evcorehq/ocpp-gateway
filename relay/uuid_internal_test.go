//go:build !functional && !integration

package relay

import (
	"regexp"
	"sync"
	"testing"
	"time"
)

// Fixed values of the test: a time and the first 13 characters of its id.
const (
	testUnixMilli = 1766300000000 // 0x19b3faf1f00
	testTimeText  = "019b3faf-1f00"
	manyIDs       = 5000
)

// uuidV7Text matches the text form of a UUID version 7 with the RFC 9562
// variant (RFC 9562 sections 4 and 5.7).
var uuidV7Text = regexp.MustCompile(
	`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`,
)

// Connection ids and boot ids are UUIDs of version 7 whose first 48 bits
// are the Unix time in milliseconds, and ids made later sort later, also
// within one millisecond and past the 4096 of the counter (ADR 0030
// section 1; RFC 9562 section 6.2).
func TestUUIDSourceSortsByCreation(t *testing.T) {
	t.Parallel()

	source := &uuidSource{
		last:    counterStart,
		counter: counterStart,
		mu:      sync.Mutex{},
	}
	now := time.UnixMilli(testUnixMilli)
	previous := ""

	for range manyIDs {
		made := source.next(now)
		if !uuidV7Text.MatchString(made) {
			t.Fatalf("next() = %q, want a UUID version 7", made)
		}

		if made <= previous {
			t.Fatalf("%q made after %q does not sort after it", made, previous)
		}

		previous = made
	}

	fresh := &uuidSource{
		last:    counterStart,
		counter: counterStart,
		mu:      sync.Mutex{},
	}

	first := fresh.next(now)
	if first[:len(testTimeText)] != testTimeText {
		t.Errorf("time bits of %q, want %s", first, testTimeText)
	}
}

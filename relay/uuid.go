package relay

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"
	"time"
)

// Layout of a UUID version 7 (RFC 9562 section 5.7): 48 bits of Unix time
// in milliseconds, the version, 12 bits of counter, the variant, random
// bits.
const (
	uuidBytes       = 16
	uuidTimeShift   = 16
	uuidCounterByte = 6
	uuidVariantByte = 8
	uuidVersion7    = 0x7000
	uuidCounterMax  = 0x0fff
	uuidVariantRFC  = 0x80
	uuidVariantMask = 0x3f
	uuidGroup2      = 4
	uuidGroup3      = 6
	uuidGroup4      = 8
	uuidGroup5      = 10
	counterStart    = 0
	oneMilli        = 1
)

// uuidSource makes UUIDs of version 7 that sort in the order they were
// made, also within one millisecond: the 12 bits after the version count
// up (RFC 9562 section 6.2, method 1). Past 4096 ids in one millisecond,
// the time moves one millisecond ahead, as section 6.2 allows.
type uuidSource struct {
	last    int64
	counter uint16
	mu      sync.Mutex
}

// next returns a new id for now, in its text form. Ids made later sort
// later (ADR 0030 section 1).
func (s *uuidSource) next(now time.Time) string {
	millis, counter := s.step(now.UnixMilli())

	var uuid [uuidBytes]byte

	//nolint:gosec // A Unix time in milliseconds is never negative here.
	binary.BigEndian.PutUint64(uuid[:uuidGroup4], uint64(millis)<<uuidTimeShift)
	binary.BigEndian.PutUint16(
		uuid[uuidCounterByte:uuidGroup4], uuidVersion7|counter,
	)

	// crypto/rand.Read never returns an error (Go 1.24 and later).
	_, _ = rand.Read(uuid[uuidGroup4:])

	uuid[uuidVariantByte] = uuidVariantRFC |
		uuid[uuidVariantByte]&uuidVariantMask

	return fmt.Sprintf("%x-%x-%x-%x-%x",
		uuid[:uuidGroup2],
		uuid[uuidGroup2:uuidGroup3],
		uuid[uuidGroup3:uuidGroup4],
		uuid[uuidGroup4:uuidGroup5],
		uuid[uuidGroup5:],
	)
}

// step returns the time and counter of the next id.
func (s *uuidSource) step(millis int64) (int64, uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case millis > s.last:
		s.last, s.counter = millis, counterStart
	case s.counter < uuidCounterMax:
		s.counter++
	default:
		s.last, s.counter = s.last+oneMilli, counterStart
	}

	return s.last, s.counter
}

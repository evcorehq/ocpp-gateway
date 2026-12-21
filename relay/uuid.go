package relay

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"
)

// Layout of a UUID version 7 (RFC 9562 section 5.7): 48 bits of Unix time
// in milliseconds, the version, random bits, the variant, random bits.
const (
	uuidBytes       = 16
	uuidTimeBytes   = 6
	uuidTimeShift   = 16
	uuidVersionByte = 6
	uuidVariantByte = 8
	uuidVersion7    = 0x70
	uuidVersionMask = 0x0f
	uuidVariantRFC  = 0x80
	uuidVariantMask = 0x3f
	uuidGroup2      = 4
	uuidGroup3      = 6
	uuidGroup4      = 8
	uuidGroup5      = 10
)

// newUUIDv7 returns a UUID version 7 (RFC 9562 section 5.7) for now, in its
// text form. Its first 48 bits are the Unix time in milliseconds, so ids
// made later sort later (ADR 0030 section 1). The other bits are random.
func newUUIDv7(now time.Time) string {
	var uuid [uuidBytes]byte

	binary.BigEndian.PutUint64(
		uuid[:uuidGroup4], uint64(now.UnixMilli())<<uuidTimeShift,
	)

	// crypto/rand.Read never returns an error (Go 1.24 and later).
	_, _ = rand.Read(uuid[uuidTimeBytes:])

	uuid[uuidVersionByte] = uuidVersion7 |
		uuid[uuidVersionByte]&uuidVersionMask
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

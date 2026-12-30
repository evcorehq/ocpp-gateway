//go:build !unit && !integration

package relay

import "time"

// Shorten gives r short limits, so the recovery tests run in a second. It
// must be called before Run. frames is the number of short frames that reach
// the limit of the bytes.
func Shorten(r *Relay, age, beatLimit time.Duration, frames int) {
	const tick = 20 * time.Millisecond

	r.limits = limits{
		age:        age,
		beatEvery:  tick,
		beatLimit:  beatLimit,
		retry:      tick,
		write:      age,
		watchEvery: tick,
		bytes:      int64(frames) * frameCost,
	}
}

package consumer

import (
	"math/rand/v2"
	"time"
)

// backoff returns the wait before retry number n (n >= 1): "full jitter", a uniformly random
// duration in [0, min(max, base * 2^(n-1))]. Spreading retries randomly keeps the partitions of
// one or more instances from all hitting a recovering database at the same moment.
func backoff(n int, base, maxWait time.Duration) time.Duration {
	ceiling := maxWait
	if n <= 63 { // beyond that, base << (n-1) overflows; the cap applies anyway
		if d := base << (n - 1); d > 0 && d < maxWait {
			ceiling = d
		}
	}
	return rand.N(ceiling + 1) //nolint:gosec // G404: jitter, not security
}

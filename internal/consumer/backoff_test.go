package consumer

import (
	"testing"
	"time"
)

func TestBackoffIsFullJitterUnderAnExponentialCeilingCappedAt30s(t *testing.T) {
	base, maxWait := DefaultRetryBase, DefaultRetryMax
	tests := []struct {
		attempt int
		ceiling time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{5, 1600 * time.Millisecond},
		{9, 25600 * time.Millisecond},
		{10, 30 * time.Second}, // 51.2 s, capped
		{64, 30 * time.Second}, // the shift would overflow
		{1000, 30 * time.Second},
	}
	for _, tt := range tests {
		var lowest, highest time.Duration = maxWait, 0
		for range 2000 {
			d := backoff(tt.attempt, base, maxWait)
			if d < 0 || d > tt.ceiling {
				t.Fatalf("attempt %d: wait %s outside [0, %s]", tt.attempt, d, tt.ceiling)
			}
			lowest, highest = min(lowest, d), max(highest, d)
		}
		// Full jitter: the waits spread over the whole range, not just near the ceiling.
		if lowest > tt.ceiling/10 || highest < tt.ceiling*9/10 {
			t.Errorf("attempt %d: waits spanned [%s, %s], want most of [0, %s]", tt.attempt, lowest, highest, tt.ceiling)
		}
	}
}

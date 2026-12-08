package outboxer

import (
	"math/rand/v2"
	"time"
)

// jitterSplit is the divisor that turns a ceiling into its jitter floor.
const jitterSplit = 2

// ExponentialBackoff returns a [RetryFunc] that defers a failed row by an
// exponentially growing delay with equal jitter.
//
// The ceiling for attempt n is base·2^(n-1), bounded by limit, so the first
// failure waits about base and the ceiling saturates at limit. The delay actually
// returned is drawn uniformly from [ceiling/2, ceiling]. The upper bound is the
// ceiling itself, so limit is the longest a row is ever deferred and a caller can
// reason about worst-case latency with that one number. The lower bound keeps a
// retry from landing near zero against a dependency that is already failing,
// while the random half still spreads replicas that failed at the same moment.
//
// A non-positive base yields no delay: the row is retried on the next dispatch
// pass. A limit below base is raised to base. It never panics and never returns a
// negative delay.
//
// It is safe for concurrent use.
func ExponentialBackoff(base, limit time.Duration) RetryFunc {
	if base <= 0 {
		return func(Delivery, error) time.Duration { return 0 }
	}

	ceilingMax := max(limit, base)

	return func(delivery Delivery, _ error) time.Duration {
		ceiling := base
		// Doubling stops at the limit, so the loop is bounded by log2(limit/base)
		// and the multiplication cannot overflow.
		for step := 1; step < delivery.Attempt && ceiling < ceilingMax; step++ {
			if ceiling > ceilingMax/jitterSplit {
				ceiling = ceilingMax

				break
			}

			ceiling *= 2
		}

		half := ceiling / jitterSplit

		return half + rand.N(ceiling-half+1) //nolint:gosec // jitter, not security
	}
}

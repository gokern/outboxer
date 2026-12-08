package outboxer_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gokern/outboxer"
)

func Test_ExponentialBackoff(t *testing.T) {
	t.Parallel()

	const draws = 2000

	// Every draw for an attempt lies in [ceiling/2, ceiling] and the draws
	// actually spread over that interval, so the jitter is neither absent nor
	// wider than promised.
	assertWindow := func(t *testing.T, retry outboxer.RetryFunc, attempt int, ceiling time.Duration) {
		t.Helper()

		lowest, highest := time.Duration(1<<62), time.Duration(0)

		for range draws {
			delay := retry(outboxer.Delivery{Attempt: attempt}, nil)
			require.GreaterOrEqual(t, delay, ceiling/2, "attempt %d", attempt)
			require.LessOrEqual(t, delay, ceiling, "attempt %d", attempt)

			lowest, highest = min(lowest, delay), max(highest, delay)
		}

		assert.Less(t, lowest, ceiling/2+ceiling/10, "attempt %d never drew near the floor", attempt)
		assert.Greater(t, highest, ceiling-ceiling/10, "attempt %d never drew near the ceiling", attempt)
	}

	t.Run("doubles from the base and saturates at the limit", func(t *testing.T) {
		t.Parallel()

		retry := outboxer.ExponentialBackoff(time.Second, 30*time.Second)

		assertWindow(t, retry, 1, time.Second)
		assertWindow(t, retry, 2, 2*time.Second)
		assertWindow(t, retry, 3, 4*time.Second)
		assertWindow(t, retry, 5, 16*time.Second)
		assertWindow(t, retry, 6, 30*time.Second)
		assertWindow(t, retry, 7, 30*time.Second)
	})

	t.Run("an absurd attempt count still returns the limit window", func(t *testing.T) {
		t.Parallel()

		retry := outboxer.ExponentialBackoff(time.Second, 30*time.Second)

		assertWindow(t, retry, 1<<30, 30*time.Second)
		assertWindow(t, retry, int(^uint(0)>>1), 30*time.Second)
	})

	t.Run("a limit that is not a power-of-two multiple of the base is not exceeded", func(t *testing.T) {
		t.Parallel()

		retry := outboxer.ExponentialBackoff(time.Second, 5*time.Second)

		assertWindow(t, retry, 3, 4*time.Second)
		assertWindow(t, retry, 4, 5*time.Second)
		assertWindow(t, retry, 40, 5*time.Second)
	})

	t.Run("a limit below the base is raised to the base", func(t *testing.T) {
		t.Parallel()

		retry := outboxer.ExponentialBackoff(4*time.Second, time.Second)

		assertWindow(t, retry, 1, 4*time.Second)
		assertWindow(t, retry, 9, 4*time.Second)
	})

	t.Run("a non-positive base retries at once", func(t *testing.T) {
		t.Parallel()

		for _, base := range []time.Duration{0, -time.Second} {
			retry := outboxer.ExponentialBackoff(base, time.Minute)

			assert.Zero(t, retry(outboxer.Delivery{Attempt: 3}, nil))
		}
	})

	t.Run("an attempt below one is treated as the first", func(t *testing.T) {
		t.Parallel()

		retry := outboxer.ExponentialBackoff(time.Second, time.Minute)

		assertWindow(t, retry, 0, time.Second)
		assertWindow(t, retry, -3, time.Second)
	})
}

func Test_MarkTimeout(t *testing.T) {
	t.Parallel()

	// It is one side of the lease invariant callers size against, so a change
	// is a change to every deployment's minimum lease.
	assert.Equal(t, 5*time.Second, outboxer.MarkTimeout)
}

func Test_Observers(t *testing.T) {
	t.Parallel()

	t.Run("calls every observer in order for each event", func(t *testing.T) {
		t.Parallel()

		var calls []string

		recorder := func(name string) outboxer.Observer {
			return outboxer.Observer{
				Published: func(context.Context, outboxer.Delivery, error) { calls = append(calls, name+".published") },
				Woke:      func() { calls = append(calls, name+".woke") },
				ListenerChanged: func(error) {
					calls = append(calls, name+".listener")
				},
				Pruned: func(int64, error) { calls = append(calls, name+".pruned") },
				Warned: func(error) { calls = append(calls, name+".warned") },
			}
		}

		observer := outboxer.Observers(recorder("a"), recorder("b"))

		observer.Published(t.Context(), outboxer.Delivery{}, nil)
		observer.Woke()
		observer.ListenerChanged(nil)
		observer.Pruned(0, nil)
		observer.Warned(nil)

		assert.Equal(t, []string{
			"a.published", "b.published", "a.woke", "b.woke", "a.listener", "b.listener",
			"a.pruned", "b.pruned", "a.warned", "b.warned",
		}, calls)
	})

	t.Run("skips the fields an observer leaves nil and keeps unset fields nil", func(t *testing.T) {
		t.Parallel()

		var warned []error

		observer := outboxer.Observers(
			outboxer.Observer{},
			outboxer.Observer{Warned: func(err error) { warned = append(warned, err) }},
		)

		assert.Nil(t, observer.Published)
		assert.Nil(t, observer.Woke)
		assert.Nil(t, observer.ListenerChanged)
		assert.Nil(t, observer.Pruned)
		require.NotNil(t, observer.Warned)

		observer.Warned(assert.AnError)
		assert.Equal(t, []error{assert.AnError}, warned)
	})

	t.Run("no observers is an observer that reports nothing", func(t *testing.T) {
		t.Parallel()

		observer := outboxer.Observers()

		assert.Nil(t, observer.Published)
		assert.Nil(t, observer.Warned)
	})
}

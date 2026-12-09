package outboxer_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gokern/outboxer"
)

// runnerFunc is a relay that needs no database: the policy under test is what
// Supervise does with the way a relay ended.
type runnerFunc func(ctx context.Context) error

func (f runnerFunc) Run(ctx context.Context) error { return f(ctx) }

// script returns a build function that hands out one scripted relay per call
// and counts the calls.
func script(builds *int, runs ...func(ctx context.Context) error) func() (outboxer.Runner, error) {
	return func() (outboxer.Runner, error) {
		run := runs[min(*builds, len(runs)-1)]
		*builds++

		return runnerFunc(run), nil
	}
}

func failsWith(err error) func(context.Context) error {
	return func(context.Context) error { return err }
}

func TestSupervise(t *testing.T) {
	t.Parallel()

	const backoff = 5 * time.Second

	t.Run("rebuilds after a storage failure, waiting the backoff, until the context ends", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			storage := errors.New("connection reset")
			start := time.Now()
			builds := 0

			var restarts []error

			err := outboxer.Supervise(ctx, script(&builds,
				failsWith(storage),
				failsWith(outboxer.ErrSchemaMismatch),
				func(ctx context.Context) error {
					cancel()
					<-ctx.Done()

					return nil
				},
			), backoff, func(err error) { restarts = append(restarts, err) })

			require.NoError(t, err)
			require.Equal(t, 3, builds)
			require.Equal(t, []error{storage, outboxer.ErrSchemaMismatch}, restarts)
			require.Equal(t, 2*backoff, time.Since(start), "one backoff before each rebuild, none after the last")
		})
	})

	t.Run("returns the stall without rebuilding", func(t *testing.T) {
		t.Parallel()

		builds := 0

		err := outboxer.Supervise(t.Context(), script(&builds, failsWith(outboxer.ErrPublishStalled)),
			time.Hour, func(error) { t.Fatal("a stall is not restarted") })

		require.ErrorIs(t, err, outboxer.ErrPublishStalled)
		require.Equal(t, 1, builds, "a rebuild would leak a second set of publisher goroutines")
	})

	t.Run("returns an incomplete shutdown even though the context ended", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		builds := 0

		err := outboxer.Supervise(ctx, script(&builds, func(context.Context) error {
			cancel()

			return outboxer.ErrShutdownIncomplete
		}), time.Hour, nil)

		require.ErrorIs(t, err, outboxer.ErrShutdownIncomplete,
			"swallowing it would exit zero over rows published but not marked")
		require.Equal(t, 1, builds)
	})

	t.Run("a relay that ran twice is returned at once", func(t *testing.T) {
		t.Parallel()

		builds := 0

		err := outboxer.Supervise(
			t.Context(),
			script(&builds, failsWith(outboxer.ErrAlreadyRun)),
			time.Hour,
			nil,
		)

		require.ErrorIs(t, err, outboxer.ErrAlreadyRun)
		require.Equal(t, 1, builds)
	})

	t.Run("a build error returns at once, unwaited", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			calls := 0

			err := outboxer.Supervise(t.Context(), func() (outboxer.Runner, error) {
				calls++

				return nil, outboxer.ErrInvalidConfig
			}, time.Hour, nil)

			require.ErrorIs(t, err, outboxer.ErrInvalidConfig)
			require.Equal(t, 1, calls)
			require.Zero(t, time.Since(start))
		})
	})

	t.Run("a failure that races the cancellation is a clean stop", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())

		err := outboxer.Supervise(ctx, script(new(int), func(context.Context) error {
			cancel()

			return errors.New("claim failed: context canceled")
		}), time.Hour, func(error) { t.Fatal("shutdown is not a restart") })

		require.NoError(t, err)
	})

	t.Run("cancellation during the backoff ends the wait", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			start := time.Now()

			go func() {
				time.Sleep(time.Second)
				cancel()
			}()

			builds := 0

			err := outboxer.Supervise(ctx, script(&builds, failsWith(errors.New("down"))), time.Hour, nil)

			require.NoError(t, err)
			require.Equal(t, 1, builds)
			require.Equal(t, time.Second, time.Since(start))
		})
	})

	t.Run("an already-ended context builds nothing", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := outboxer.Supervise(ctx, func() (outboxer.Runner, error) {
			t.Fatal("build must not run after shutdown began")

			return nil, errors.New("unreachable")
		}, time.Hour, nil)

		require.NoError(t, err)
	})

	t.Run("a backoff that would spin is refused before build runs", func(t *testing.T) {
		t.Parallel()

		for _, bad := range []time.Duration{0, -time.Second} {
			err := outboxer.Supervise(t.Context(), func() (outboxer.Runner, error) {
				t.Fatal("build must not run")

				return nil, errors.New("unreachable")
			}, bad, nil)

			require.ErrorIs(t, err, outboxer.ErrInvalidConfig)
		}
	})
}

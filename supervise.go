package outboxer

import (
	"context"
	"errors"
	"time"

	"github.com/gokern/werr/v2"
)

// Runner is the single-use drain loop Supervise drives. *Relay is one; a
// caller wraps it to add behavior around each attempt, such as recovering a
// panic so that it too is rebuilt, or substitutes a fake to test its own
// policy.
type Runner interface {
	Run(ctx context.Context) error
}

// Supervise keeps an outbox draining across failures by building a fresh Relay
// and running it, over and over, until ctx ends. It is the loop of
// [ExampleSupervise] as a function.
//
// A Relay is single-use, so carrying on after a failure means building another
// one. build is called once per attempt and must return a new Relay each time;
// returning the same relay twice fails with [ErrAlreadyRun].
//
// A relay that stops with any other error is rebuilt after backoff, which is
// the same fixed wait for every restart. That covers what the relay reports for
// a database it cannot use: a failover, a pooler restart or a terminated
// connection, a storage failure on the mark, a schema that is not there yet.
// Each clears on its own or is worth waiting for, and how long an unreachable
// database deserves waiting is the caller's to say by cancelling ctx. onRestart,
// when non-nil, is called with the error before each wait; it is the place to
// log and count restarts, and it must return quickly. Supervise itself logs
// nothing.
//
// Supervise returns, and never rebuilds, in these cases:
//
//   - ctx ended: it returns nil, whether the relay stopped cleanly or lost a
//     race with the cancellation. Shutdown is not a failure, and an error that
//     arrives with it is not reported.
//   - [ErrPublishStalled] or [ErrShutdownIncomplete]: it returns that error,
//     wrapped, even if ctx ended too. Both leave publisher goroutines running,
//     and still holding pool connections, that nothing in Go can reclaim, so a
//     rebuild would leak another set on every pass. Only a fresh process
//     recovers, and a caller that dropped the second error at shutdown would
//     exit zero over rows published but not marked.
//   - [ErrAlreadyRun]: build returned a relay that already ran. The next
//     attempt fails identically, so it returns the error at once.
//   - build failed: it returns that error, wrapped, at once. A constructor
//     error such as [ErrInvalidConfig] is configuration, not a condition, and
//     the next attempt fails identically.
//
// backoff must be positive: a zero wait would rebuild in a hot loop against a
// database that is down, and Supervise rejects it with [ErrInvalidConfig]
// before calling build. Pick it long enough that a reconnecting database does
// not spin the build and short enough that a crashed relay is back inside the
// liveness window of whatever watches it.
//
// A panic in build or in the runner is not recovered here; it propagates. Wrap
// the Runner to recover it per attempt.
func Supervise(
	ctx context.Context,
	build func() (Runner, error),
	backoff time.Duration,
	onRestart func(err error),
) error {
	if backoff <= 0 {
		return werr.Wrapf(ErrInvalidConfig, "Supervise backoff must be positive, got %s", backoff)
	}

	for ctx.Err() == nil {
		relay, err := build()
		if err != nil {
			return werr.Wrap(err)
		}

		err = relay.Run(ctx)
		if isFinal(err) {
			return werr.Wrap(err)
		}

		if ctx.Err() != nil {
			return nil //nolint:nilerr // shutdown is not a failure, and an error racing it is not reported
		}

		if onRestart != nil {
			onRestart(err)
		}

		pause(ctx, backoff)
	}

	return nil
}

// pause waits out the restart backoff, ending early when ctx does.
func pause(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// isFinal reports whether err is one a supervisor must return instead of
// rebuilding through.
func isFinal(err error) bool {
	return errors.Is(err, ErrPublishStalled) ||
		errors.Is(err, ErrShutdownIncomplete) ||
		errors.Is(err, ErrAlreadyRun)
}

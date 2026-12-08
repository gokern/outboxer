package outboxer

import (
	"context"
	"time"

	"github.com/gokern/panics"
	"github.com/gokern/werr/v2"
)

// retryDelay asks the caller's policy when a failed row is due again.
//
// A policy that panics forfeits its say, not the process: the row falls back to
// the default one-lease deferral, and the panic is reported through Warned.
func (r *Relay) retryDelay(delivery Delivery, cause error) time.Duration {
	var delay time.Duration

	panicked := panics.Catch(func() { delay = r.cfg.retry(delivery, cause) })
	if panicked != nil {
		r.observeWarn(werr.Wrapf(panicked, "RetryFunc for %s id=%d", r.cfg.table, delivery.ID))

		return r.cfg.lease
	}

	return delay
}

// deferRow pushes a failed row's due time out by the caller's policy.
//
// A failed deferral is not fatal, unlike a failed mark: the lease already
// covers it, so the row comes back on its own. It is reported and not
// swallowed, and if the database is genuinely gone the next claim says so.
//
// The write applies only while this delivery's claim is still the row's latest.
// A delivery that outlived its lease changes nothing, and the claim that
// replaced it decides the row's due time.
func (r *Relay) deferRow(ctx context.Context, delivery Delivery, cause error) {
	delay := r.retryDelay(delivery, cause)
	if delay < 0 {
		r.observeWarn(werr.Wrapf(ErrRetryNegative, "%s id=%d: delay %s",
			r.cfg.table, delivery.ID, delay))

		delay = 0
	}

	deferCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), MarkTimeout)
	defer cancel()

	tag, err := r.pool.Exec(deferCtx, r.stmt.deferTo, delivery.ID, delay.Seconds(), delivery.Attempt)
	if err != nil {
		r.observeWarn(werr.Wrapf(asSchemaError(err), "defer %s id=%d by %s",
			r.cfg.table, delivery.ID, delay))
	} else if tag.RowsAffected() > 0 {
		// Zero rows means the claim moved on while this delivery was in flight:
		// the row is leased again or already published, and its due time is
		// not this delivery's to set.
		r.noteDeferral(time.Now().Add(delay))
	}

	r.observePublish(context.WithoutCancel(ctx), delivery, cause)
}

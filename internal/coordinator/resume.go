package coordinator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

var (
	errCheckpoint   = errors.New("cannot record container transition")
	errReadyTimeout = errors.New("readiness timeout")
)

// Keep the last diagnosis in the journal until this pass finds a new
// service failure. Cancellation or a crash can interrupt any checkpoint.
type resumePass struct {
	transaction

	reported bool
}

func (tx *resumePass) report(message string) {
	if !tx.reported {
		tx.run.Error = message
		tx.reported = true
	}
}

// resume always rechecks completed targets, so a failed or replaced database
// blocks its clients even if a previous attempt had seen it healthy.
func (tx transaction) resume(ctx context.Context) error {
	order, err := tx.run.Order()
	if err != nil {
		return err
	}

	if err := tx.beginResume(ctx); err != nil {
		return err
	}

	pass := resumePass{transaction: tx}
	targets := tx.targets()

	var failures []error

	for _, wave := range order.Start {
		for _, name := range wave {
			target := targets[name]
			if target.Step == journal.Released || !dependenciesReady(target, targets) {
				continue
			}

			err := pass.restore(ctx, target, targets)
			if errors.Is(err, errCheckpoint) {
				return err
			}

			if err != nil {
				failures = append(failures, fmt.Errorf("resume %q: %w", name, err))
			}

			if err := pass.record(ctx, target, err); err != nil {
				return errors.Join(append(failures, err)...)
			}
		}
	}

	if len(failures) != 0 {
		return errors.Join(failures...)
	}

	return pass.completeResume(ctx)
}

func (tx transaction) beginResume(ctx context.Context) error {
	// A cancelled retry leaves ready targets untouched. Coming from
	// verifying, every inspection finished, so we must save that result
	// even if the caller disconnected after the final reply.
	if err := ctx.Err(); err != nil && tx.run.Phase != journal.Verifying {
		return fmt.Errorf("begin resume: %w", err)
	}

	tx.run.Phase = journal.Resuming
	for i := range tx.run.Targets {
		target := &tx.run.Targets[i]
		if target.Step == journal.Ready {
			// Recheck, but do not start a completed target again if an
			// operator has stopped it since the previous attempt.
			target.Step = journal.Pending
		}
	}

	if err := tx.store.Save(tx.run); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("resume after checkpoint: %w", err)
	}

	return nil
}

func (tx *resumePass) record(ctx context.Context, target *journal.Target, failure error) error {
	switch {
	case failure == nil:
		target.Step = journal.Ready
	case errors.Is(failure, context.Canceled), errors.Is(failure, ctx.Err()) && !errors.Is(failure, errReadyTimeout):
		// The caller disconnected or reached its own deadline.
	default:
		tx.report(summary(target, failure))
	}

	return tx.store.Save(tx.run)
}

func dependenciesReady(target *journal.Target, targets map[string]*journal.Target) bool {
	for _, dep := range target.Requires {
		if step := targets[dep].Step; step != journal.Ready && step != journal.Released {
			return false
		}
	}

	return true
}

// An independent service can exit while another branch is waiting for
// readiness. Check the entire plan before issuing the end receipt.
func (tx *resumePass) completeResume(ctx context.Context) error {
	var failures []error

	for i := range tx.run.Targets {
		target := &tx.run.Targets[i]
		if target.Step == journal.Skipped || target.Step == journal.Released {
			continue
		}

		if err := tx.recheckReady(ctx, target); err != nil {
			failures = append(failures, err)
		}
	}

	if err := ctx.Err(); err != nil {
		// A Docker read may return only the caller's custom cause.
		failures = append(failures, fmt.Errorf("complete resume: %w", err))
	}

	if len(failures) != 0 {
		return errors.Join(append(failures, tx.store.Save(tx.run))...)
	}

	warning := tx.run.Warning()
	if err := tx.store.Complete(tx.run.TicketHash, warning); err != nil {
		return err
	}

	return inconsistency(warning)
}

// Recheck each prerequisite immediately before releasing a dependent.
func (tx *resumePass) recheck(ctx context.Context, target *journal.Target, targets map[string]*journal.Target) error {
	for _, name := range target.Requires {
		dep := targets[name]
		if dep.Step == journal.Released {
			continue
		}

		if err := tx.recheckReady(ctx, dep); err != nil {
			return fmt.Errorf("prerequisite %w", err)
		}
	}

	return nil
}

// recheckReady confirms that a target recorded as ready still is. It runs
// before a dependent starts and again before the end receipt is written.
func (tx *resumePass) recheckReady(ctx context.Context, target *journal.Target) error {
	if target.Step != journal.Ready {
		return fmt.Errorf("%q: %w: %s", target.Name, errState, target.Step)
	}

	state, err := tx.inspectTarget(ctx, target)
	if err == nil && ready(target, state) {
		return nil
	}

	// A cancelled request or an unavailable Docker Engine says nothing about
	// the service. Keep the step and the public error unchanged so status
	// does not report a healthy service as lost. The caller still fails, so
	// nothing starts on this unverified state and no receipt is written. The
	// next pass rechecks every ready target from the start anyway.
	if err != nil && !errors.Is(err, plan.ErrGone) && !errors.Is(err, plan.ErrIdentity) {
		return fmt.Errorf("%q: %w", target.Name, err)
	}

	// The container stopped, became unhealthy, was removed or changed
	// identity. Once ready, a manually stopped service must stay stopped.
	// Pending permits reinspection without authorizing another start.
	target.Step = journal.Pending
	tx.report(target.Name + " is no longer ready")

	if err == nil {
		err = errState
	}

	return fmt.Errorf("%q: %w", target.Name, err)
}

// restore bounds the whole attempt by the target's readiness timeout. Only
// that deadline means the service was too slow. A Docker read can time out
// on its own shorter deadline, which says nothing about the service.
func (tx *resumePass) restore(ctx context.Context, target *journal.Target, targets map[string]*journal.Target) error {
	ctx, cancel := context.WithTimeoutCause(ctx, target.ReadyTimeout, errReadyTimeout)
	defer cancel()

	err := tx.restoreWithin(ctx, target, targets)
	if err == nil || ctx.Err() == nil {
		return err
	}

	// The HTTP transport may return the cancellation cause instead of
	// ctx.Err(). Keep both so callers can still recognize the deadline.
	if errors.Is(err, context.Cause(ctx)) && !errors.Is(err, ctx.Err()) {
		return fmt.Errorf("%w: %w", err, ctx.Err())
	}

	if errors.Is(err, context.DeadlineExceeded) && errors.Is(context.Cause(ctx), errReadyTimeout) {
		return fmt.Errorf("%w: %w", errReadyTimeout, err)
	}

	return err
}

func (tx *resumePass) restoreWithin(
	ctx context.Context, target *journal.Target, targets map[string]*journal.Target,
) error {
	if err := tx.settleIntent(ctx, target); err != nil {
		return err
	}

	state, err := tx.inspectTarget(ctx, target)
	if err != nil {
		return err
	}

	if err := tx.recheck(ctx, target, targets); err != nil {
		return err
	}

	// Either side of the dependency can change during an inspection.
	// Check the target again after potentially slow prerequisite reads,
	// and check its dependencies after waiting for readiness.
	if len(target.Requires) != 0 && state.Status == exited && target.Step != journal.Pending {
		state, err = tx.inspectTarget(ctx, target)
		if err != nil {
			return err
		}
	}

	if state.Status == exited && target.Step != journal.Pending {
		state, err = tx.start(ctx, target, state)
		if err != nil {
			return err
		}
	}

	if err := tx.waitReady(ctx, target, state); err != nil {
		return err
	}

	return tx.recheck(ctx, target, targets)
}

// settleIntent resolves a request recorded before an interruption.
func (tx transaction) settleIntent(ctx context.Context, target *journal.Target) error {
	if target.Step != journal.Stopping && target.Step != journal.Starting {
		return nil
	}

	step := journal.Started
	if target.Step == journal.Stopping {
		step = journal.Stopped
	}

	err := tx.runtime.AwaitSettled(ctx, target.ContainerID, target.Step, target.StartObservation)
	if errors.Is(err, plan.ErrRefused) && target.Step == journal.Starting {
		// Docker rolled the start back. Start the stopped target again.
		step, err = journal.Stopped, nil
	}

	if err != nil {
		return fmt.Errorf("previous %s request unresolved: %w", target.Step, err)
	}

	return tx.checkpoint(target, step)
}

func (tx transaction) checkpoint(target *journal.Target, step string) error {
	target.Step = step

	if err := tx.store.Save(tx.run); err != nil {
		return fmt.Errorf("%w: %w", errCheckpoint, err)
	}

	return nil
}

// Replace the entire observation before dispatch. A retry must never
// inherit a response that belonged to the previous request.
func (tx transaction) start(ctx context.Context, target *journal.Target, before plan.Snapshot) (plan.Snapshot, error) {
	previous := target.Step

	tx.run.Attempts++
	target.StartObservation = journal.StartObservation{
		StartBaseline:      before.StartedAt,
		StartErrorWasEmpty: !before.HasStateError,
	}

	if err := tx.checkpoint(target, journal.Starting); err != nil {
		return plan.Snapshot{}, err
	}

	if err := ctx.Err(); err != nil {
		// Cancellation during the checkpoint happened before dispatch.
		return plan.Snapshot{}, errors.Join(err, tx.checkpoint(target, previous))
	}

	startErr := tx.runtime.Start(ctx, target.ContainerID)
	if errors.Is(startErr, plan.ErrRefused) {
		// A definite refusal cannot take effect later. Keep the
		// previous step so the next recovery attempt starts it again.
		return plan.Snapshot{}, errors.Join(startErr, tx.checkpoint(target, previous))
	}

	if errors.Is(startErr, plan.ErrStartFailureReported) {
		// The next inspection can fail or outlive this worker. Preserve
		// the reply while keeping the same request pending for inspection.
		target.StartFailureReported = true
		if err := tx.checkpoint(target, journal.Starting); err != nil {
			return plan.Snapshot{}, errors.Join(startErr, err)
		}
	}

	if startErr != nil {
		err := tx.runtime.AwaitSettled(ctx, target.ContainerID, target.Step, target.StartObservation)
		if errors.Is(err, plan.ErrRefused) {
			// For example a port conflict. The next attempt may start it.
			return plan.Snapshot{}, errors.Join(startErr, err, tx.checkpoint(target, previous))
		}

		if err != nil {
			return plan.Snapshot{}, errors.Join(startErr, err)
		}
	}

	// A service can exit again during startup. Recovery can retry a
	// completed start, even if its readiness check never succeeded.
	if err := tx.checkpoint(target, journal.Started); err != nil {
		return plan.Snapshot{}, err
	}

	state, err := tx.inspectTarget(ctx, target)
	if err != nil {
		return plan.Snapshot{}, errors.Join(startErr, err)
	}

	if state.Status != running {
		return plan.Snapshot{}, errors.Join(startErr, fmt.Errorf("%w after start: %q", errState, state.Status))
	}

	return state, nil
}

func ready(target *journal.Target, state plan.Snapshot) bool {
	return state.Status == running && (target.Ready == running || state.Health == "healthy")
}

func (tx transaction) waitReady(ctx context.Context, target *journal.Target, state plan.Snapshot) error {
	const interval = time.Second

	for !ready(target, state) {
		if state.Status != running {
			return fmt.Errorf("%w: %q", errState, state.Status)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for readiness: %w", ctx.Err())
		case <-time.After(interval):
		}

		next, err := tx.inspectTarget(ctx, target)
		if err != nil {
			return err
		}

		state = next
	}

	return nil
}

// Persist a public description only. Runtime errors can contain private details.
func summary(target *journal.Target, err error) string {
	switch {
	case errors.Is(err, errReadyTimeout):
		return fmt.Sprintf("%s did not become %s within %s", target.Name, target.Ready, target.ReadyTimeout)
	case errors.Is(err, plan.ErrIdentity):
		return target.Name + " identity changed, manual review required"
	default:
		return target.Name + " could not be restored"
	}
}

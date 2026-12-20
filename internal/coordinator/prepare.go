package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

func (tx transaction) prepare(ctx context.Context) error {
	order, err := tx.run.Order()
	if err != nil {
		return err
	}

	targets := tx.targets()

	for _, wave := range order.Stop {
		for _, name := range wave {
			if err := tx.stop(ctx, targets[name]); err != nil {
				return fmt.Errorf("stop %q: %w", name, err)
			}
		}
	}

	if err := tx.verifyPrepared(ctx); err != nil {
		return err
	}

	ended, err := tx.ownerEnded(ctx)
	if err != nil {
		return err
	}

	if ended {
		return fmt.Errorf("hook owner exited or restarted: %w", errState)
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("prepare: %w", err)
	}

	tx.run.Phase = journal.BackingUp

	return tx.store.Save(tx.run)
}

// A previous target may have restarted while its peers were stopping.
func (tx transaction) verifyPrepared(ctx context.Context) error {
	for _, target := range tx.run.Targets {
		state, err := tx.inspectTarget(ctx, &target)
		if err != nil {
			return fmt.Errorf("verify %q: %w", target.Name, err)
		}

		if target.ContainerStartedAt != "" && state.StartedAt != target.ContainerStartedAt {
			return fmt.Errorf("%q restarted during preparation: %w", target.Name, errState)
		}

		if target.Step == journal.Skipped {
			if state.Status != target.Before {
				return fmt.Errorf("%q changed during preparation: %w", target.Name, errState)
			}
		} else if err := checkExit(&target, state); err != nil {
			return fmt.Errorf("verify %q: %w", target.Name, err)
		}
	}

	return nil
}

// stopGrace lets Docker's reply arrive after its own stop timeout, which
// ends with a kill. Otherwise a slow stop would leave an unresolved intent.
const stopGrace = 10 * time.Second

func (tx transaction) stop(ctx context.Context, target *journal.Target) error {
	before, err := tx.inspectTarget(ctx, target)
	if err != nil {
		return err
	}

	if before.Status != running {
		return fmt.Errorf("%w before stop: %q", errState, before.Status)
	}

	target.Step = journal.Stopping
	tx.run.Attempts++

	if err := tx.store.Save(tx.run); err != nil {
		target.Step = journal.Pending
		return err
	}

	if err := ctx.Err(); err != nil {
		// Cancellation during the checkpoint happened before dispatch.
		target.Step = journal.Pending
		return fmt.Errorf("before stop: %w", err)
	}

	// The preflight inspection and durable intent have their own cost.
	// Give Docker the full configured interval starting at dispatch.
	deadline := time.Now().Add(target.StopTimeout).Add(stopGrace)

	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	if err := tx.runtime.Stop(ctx, target.ContainerID, target.StopTimeout); err != nil {
		if errors.Is(err, plan.ErrRefused) {
			// Only a definite refusal can clear the outstanding intent.
			return errors.Join(fmt.Errorf("request stop: %w", err), tx.checkpoint(target, journal.Stopped))
		}

		// Keep the intent until rollback has established the outcome.
		return fmt.Errorf("request stop: %w", err)
	}

	after, err := tx.inspectTarget(ctx, target)
	if err != nil {
		return err
	}

	if after.Status == exited {
		target.Step = journal.Stopped
		target.ExitCode = &after.ExitCode
		target.OOMKilled = after.OOMKilled

		if err := tx.store.Save(tx.run); err != nil {
			return err
		}
	}

	return checkExit(target, after)
}

func checkExit(target *journal.Target, state plan.Snapshot) error {
	if state.Status != exited {
		return fmt.Errorf("%w after stop: %q", errState, state.Status)
	}

	if state.OOMKilled || !slices.Contains(target.ExitCodes, state.ExitCode) {
		return fmt.Errorf("%w: exit code %d, OOM killed %t", errState, state.ExitCode, state.OOMKilled)
	}

	return nil
}

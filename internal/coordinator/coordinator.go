// Package coordinator journals service transitions and recovers interrupted backups.
package coordinator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

// Runtime must address the exact, immutable ID and respect context deadlines.
// Resolve is used only while preparing a new run.
type Runtime interface {
	plan.Resolver
	Inspect(ctx context.Context, id string) (plan.Snapshot, error)
	// Stop asks the runtime to kill the container after timeout. The context
	// deadline is later, so the reply settles the request.
	Stop(ctx context.Context, id string, timeout time.Duration) error
	// If Start returns plan.ErrStartFailureReported, inspect the container
	// before deciding whether the request settled.
	Start(ctx context.Context, id string) error
	// AwaitSettled may return nil only when an earlier request cannot
	// still take effect. One observation of "running" is insufficient.
	// For a start, attempt includes the last inspection before dispatch
	// and any failure reported by the runtime for that exact request.
	// plan.ErrRefused reports a request that settled without its effect.
	AwaitSettled(ctx context.Context, id, step string, attempt journal.StartObservation) error
}

type Coordinator struct {
	Runtime Runtime
}

type Mode string

const (
	Command Mode = "command"
	Hooks   Mode = "hooks"
	running      = "running"
	exited       = "exited"
)

var (
	ErrTicket      = errors.New("ticket does not match this backup")
	ErrActive      = errors.New("unfinished run")
	ErrUnconfirmed = errors.New("backup may still be running")
	ErrRunID       = errors.New("run ID does not match the active run")
	ErrChanged     = errors.New("recovery state changed, check status and confirm again")
	// ErrInconsistent follows a completed recovery when a target changed
	// or the backup's consistency could not be established.
	ErrInconsistent = errors.New("backup may be inconsistent")
	errOwnerStart   = errors.New("invalid or missing hook owner start time")
	errRelease      = errors.New("only targets that were running can be released")
	errUnsettled    = errors.New("unresolved Docker request, verify before using --confirm-actions-settled")
	errState        = errors.New("unexpected container state")
	errMode         = errors.New("invalid backup mode or missing hook owner")
)

// Prepare reserves the whole state directory. A successful return is the
// first point at which the caller may allow its backup to start.
func (c Coordinator) Prepare(ctx context.Context, cfg *config.Config, name string, mode Mode) (string, error) {
	return c.prepare(ctx, cfg, name, mode, "")
}

// Begin binds the private capability to the plan before the first stop.
func (c Coordinator) Begin(ctx context.Context, cfg *config.Config, name, ticket string) (string, error) {
	if ticket == "" {
		return "", ErrTicket
	}

	return c.prepare(ctx, cfg, name, Hooks, fingerprint(name, ticket))
}

// Override records what an operator confirmed independently of Docker.
type Override struct {
	// Observed binds a queued confirmation to the phase and requests the
	// operator saw. The run ID alone survives both a grant and a new start.
	Observed *journal.Run
	// SettledAt is the action reference the operator inspected before
	// confirming all outstanding Docker requests have finished.
	SettledAt string
	// Release names targets to leave in their current state, for example a
	// container that was removed or replaced during the backup.
	Release []string
}

// Finish is the explicit assertion that a particular backup has ended.
// A stale completion request must never release a different reservation.
func (c Coordinator) Finish(ctx context.Context, dir, id string) error {
	return c.FinishWith(ctx, dir, id, Override{})
}

// FinishWith also applies operator overrides to the matching run.
func (c Coordinator) FinishWith(ctx context.Context, dir, id string, override Override) error {
	if id == "" {
		return ErrRunID
	}

	return c.reconcile(ctx, dir, confirmation{id: id, override: override})
}

// End accepts the matching ticket, including retries after a lost reply.
func (c Coordinator) End(ctx context.Context, dir, name, ticket string) error {
	if ticket == "" {
		return ErrTicket
	}

	return c.reconcile(ctx, dir, confirmation{key: fingerprint(name, ticket)})
}

// Recover handles an interrupted preparation or resume automatically.
// A backup that may still be reading data keeps its reservation.
func (c Coordinator) Recover(ctx context.Context, dir string) error {
	return c.reconcile(ctx, dir, confirmation{})
}

func fingerprint(name, ticket string) string {
	digest := sha256.Sum256([]byte(name + "\x00" + ticket))
	return hex.EncodeToString(digest[:])
}

func (c Coordinator) prepare(
	ctx context.Context, cfg *config.Config, name string, mode Mode, key string,
) (string, error) {
	var id string

	err := withLock(cfg.StateDir, journal.Lock, func(store *journal.Store) error {
		active, err := store.Read()
		if err == nil {
			return fmt.Errorf("%w %q for plan %q", ErrActive, active.RunID, active.Plan)
		}

		if !errors.Is(err, journal.ErrIdle) {
			return err
		}

		if key != "" {
			done, _, err := store.Completed(key)
			if err != nil {
				return err
			}

			if done {
				return ErrTicket
			}
		}

		run, err := c.freeze(ctx, cfg, name, mode)
		if err != nil {
			return err
		}

		run.TicketHash = key

		id = run.RunID
		if err := store.Save(run); err != nil {
			return err
		}

		current := transaction{runtime: c.Runtime, store: store, run: run}
		if err := current.prepare(ctx); err != nil {
			// The caller has not been granted the reservation. Roll back
			// under the same lock even if its context was cancelled.
			return errors.Join(err, current.resume(context.WithoutCancel(ctx)))
		}

		return nil
	})

	return id, err
}

type confirmation struct {
	id, key  string
	override Override
}

// automatic is the daemon's own check without a hook or an operator.
func (proof confirmation) automatic() bool { return proof.id == "" && proof.key == "" }

func (proof confirmation) idle(store *journal.Store) error {
	if proof.key == "" {
		if proof.id != "" {
			return journal.ErrIdle
		}

		return nil
	}

	done, warning, err := store.Completed(proof.key)
	if err != nil {
		return err
	}

	if !done {
		return ErrTicket
	}

	return inconsistency(warning)
}

// InconsistencyError follows a completed recovery and carries the warning.
// The warning uses public descriptions and configured target names only.
type InconsistencyError struct {
	Warning string
}

func (e *InconsistencyError) Error() string { return ErrInconsistent.Error() + ": " + e.Warning }

func (*InconsistencyError) Is(target error) bool { return target == ErrInconsistent }

func inconsistency(warning string) error {
	if warning == "" {
		return nil
	}

	return &InconsistencyError{Warning: warning}
}

func (c Coordinator) reconcile(ctx context.Context, dir string, proof confirmation) error {
	lock := journal.Lock
	if proof.override.SettledAt != "" {
		// A writer can still dispatch a saved attempt. Never queue the
		// operator's claim that all outstanding requests have settled.
		lock = journal.TryLock
	}

	return withLock(dir, lock, func(store *journal.Store) error {
		run, err := store.Read()
		if errors.Is(err, journal.ErrIdle) {
			return proof.idle(store)
		}

		if err != nil {
			return err
		}

		if err := proof.matches(run); err != nil {
			return err
		}

		current := transaction{runtime: c.Runtime, store: store, run: run}
		if err := current.endBackup(ctx, proof); err != nil {
			return err
		}

		return current.resume(ctx)
	})
}

func (proof confirmation) matches(run *journal.Run) error {
	if proof.id != "" && proof.id != run.RunID {
		return ErrRunID
	}

	// Check under the writer lock, before any release or settlement.
	// The same run ID can span multiple attempts to start a service.
	if ref := proof.override.SettledAt; ref != "" && ref != run.ActionRef() {
		return ErrChanged
	}

	if seen := proof.override.Observed; seen != nil &&
		(seen.RunID != run.RunID || seen.Phase != run.Phase || seen.Attempts != run.Attempts) {
		return ErrChanged
	}

	if proof.key != "" && proof.key != run.TicketHash {
		return ErrTicket
	}

	return nil
}

// endBackup accepts the confirmation and applies operator overrides.
// Without a hook or an operator, only the owner's exit ends a backup.
func (tx transaction) endBackup(ctx context.Context, proof confirmation) error {
	if proof.automatic() && tx.run.Phase == journal.BackingUp {
		if err := tx.confirmOwnerEnded(ctx); err != nil {
			return err
		}
	}

	if err := tx.release(ctx, proof.override); err != nil {
		return err
	}

	if tx.run.Phase == journal.BackingUp {
		// A matching end remains valid after its client disconnects. Save
		// it before consulting the context so a live owner cannot block
		// recovery and an unstarted check cannot look interrupted.
		tx.run.Phase = journal.BackupEnded
		tx.run.Error = ""

		if err := tx.store.Save(tx.run); err != nil {
			return err
		}
	}

	if tx.run.Phase == journal.BackupEnded || tx.run.Phase == journal.Verifying {
		return tx.verifyBackup(ctx)
	}

	if proof.override.SettledAt != "" {
		settlePrevious(tx.run)
	}

	return nil
}

func (tx transaction) verifyBackup(ctx context.Context) error {
	interrupted := tx.run.Phase == journal.Verifying
	if !interrupted {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("before verification: %w", err)
		}

		tx.run.Phase = journal.Verifying
		if err := tx.store.Save(tx.run); err != nil {
			return err
		}
	}

	if err := tx.verifyQuiesced(ctx); err != nil {
		return err
	}

	// A temporary change may have vanished before the previous worker
	// could save it. Prefer concrete findings after merging.
	if interrupted && tx.run.Warning == "" {
		tx.run.Warning = "backup verification was interrupted"
	}

	return nil
}

func (c Coordinator) freeze(ctx context.Context, cfg *config.Config, name string, mode Mode) (*journal.Run, error) {
	if mode != Command && mode != Hooks {
		return nil, errMode
	}

	preview, err := plan.Build(ctx, cfg, name, c.Runtime)
	if err != nil {
		return nil, err
	}

	run := &journal.Run{
		Version: journal.Version, RunID: rand.Text(), StartedAt: time.Now().UTC(),
		Plan: name, Phase: journal.Preparing, Targets: make([]journal.Target, 0, len(preview.Rows)),
	}

	if mode == Hooks {
		if preview.HookOwner == nil {
			return nil, errMode
		}

		born := plan.StartTime(preview.HookOwner.StartedAt)
		if born.IsZero() {
			return nil, errOwnerStart
		}

		run.Owner = &journal.Owner{ContainerID: preview.HookOwner.ID, StartedAt: born}
	}

	for _, row := range preview.Rows {
		spec := cfg.Targets[row.Target]

		step := journal.Pending
		if row.Container.Status != running {
			step = journal.Skipped
		}

		run.Targets = append(run.Targets, journal.Target{
			Name: row.Target, ContainerID: row.Container.ID, Before: row.Container.Status, Step: step,
			Requires: slices.Clone(spec.Requires), Ready: spec.Ready, ReadyTimeout: spec.ReadyTimeout,
			StopTimeout: spec.StopTimeout, ExitCodes: slices.Clone(spec.ExitCodes),
			ContainerName: row.Container.Name, ContainerStartedAt: row.Container.StartedAt,
		})
	}

	return run, nil
}

// The lock is short-lived across a backup. The durable run remains reserved
// between calls, including when a process exits without calling Finish.
func withLock(dir string, lock func(string) (*journal.Store, error), fn func(*journal.Store) error) (err error) {
	store, err := lock(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()

	return fn(store)
}

type transaction struct {
	runtime Runtime
	store   *journal.Store
	run     *journal.Run
}

func (tx transaction) inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return plan.Snapshot{}, fmt.Errorf("inspect container: %w", err)
	}

	state, err := tx.runtime.Inspect(ctx, id)
	if err != nil {
		return plan.Snapshot{}, fmt.Errorf("inspect container: %w", err)
	}

	if state.ID != id || state.Self {
		return plan.Snapshot{}, plan.ErrIdentity
	}

	return state, nil
}

// A replacement can claim the original name while the old ID still exists.
// Starting the renamed container could then create two writers to one volume.
// Older journals have no name and retain their original ID-only checks.
func (tx transaction) inspectTarget(ctx context.Context, target *journal.Target) (plan.Snapshot, error) {
	state, err := tx.inspect(ctx, target.ContainerID)
	if err == nil && target.ContainerName != "" && state.Name != target.ContainerName {
		return plan.Snapshot{}, plan.ErrIdentity
	}

	return state, err
}

func (tx transaction) ownerEnded(ctx context.Context) (bool, error) {
	owner := tx.run.Owner
	if owner == nil {
		return false, nil
	}

	state, err := tx.inspect(ctx, owner.ContainerID)
	if errors.Is(err, plan.ErrGone) {
		// Docker removes a container only after its processes have exited.
		return true, nil
	}

	if err != nil {
		return false, err
	}

	if state.Status == exited || state.Status == "dead" {
		return true, nil
	}

	if state.Status != running {
		return false, fmt.Errorf("hook owner: %w %q", errState, state.Status)
	}

	born := plan.StartTime(state.StartedAt)
	if born.IsZero() {
		return false, errOwnerStart
	}

	if born.Before(owner.StartedAt) {
		return false, plan.ErrIdentity
	}

	return born.After(owner.StartedAt), nil
}

func (tx transaction) targets() map[string]*journal.Target {
	targets := make(map[string]*journal.Target, len(tx.run.Targets))
	for i := range tx.run.Targets {
		target := &tx.run.Targets[i]
		targets[target.Name] = target
	}

	return targets
}

// A live owner is normal during a backup. Only persist changes in the
// diagnostic when Docker becomes unavailable or comes back.
func (tx transaction) confirmOwnerEnded(ctx context.Context) error {
	ended, err := tx.ownerEnded(ctx)
	if ended && err == nil {
		return nil
	}

	diagnostic := ErrUnconfirmed.Error()
	if err == nil && tx.run.Owner != nil {
		diagnostic = ""
	}

	if tx.run.Error == diagnostic {
		return errors.Join(ErrUnconfirmed, err)
	}

	tx.run.Error = diagnostic

	return errors.Join(ErrUnconfirmed, err, tx.store.Save(tx.run))
}

// verifyQuiesced runs before services come back. Any target that ran,
// disappeared or changed identity could have modified the data being read.
// The backup has ended, so individual inspection errors become warnings.
// A repeated pass merges its findings into the warning of earlier passes.
func (tx transaction) verifyQuiesced(ctx context.Context) error {
	findings := parseWarnings(tx.run.Warning)
	tx.run.Warning = findings.text()

	// Only a target left uninspected makes the check incomplete. A caller
	// that disconnects after the last inspection does not.
	complete := true

	for _, target := range tx.run.Targets {
		if ctx.Err() != nil {
			complete = false
			break
		}

		state, err := tx.inspectTarget(ctx, &target)

		var note string

		switch {
		case errors.Is(err, plan.ErrGone), errors.Is(err, plan.ErrIdentity):
			note = changedNote
		case err != nil && ctx.Err() != nil:
			complete = false
			continue
		case err != nil:
			note = unverifiedNote
		case state.Status != quiescedState(target),
			target.ContainerStartedAt != "" && state.StartedAt != target.ContainerStartedAt:
			note = changedNote
		default:
			continue
		}

		if !findings.add(target.Name, note) {
			continue
		}

		// A temporary rename can disappear before the next worker retries.
		// Persist each new finding before another Docker call.
		if warning := findings.text(); warning != tx.run.Warning {
			tx.run.Warning = warning
			if err := tx.store.Save(tx.run); err != nil {
				return err
			}
		}
	}

	if !complete {
		return fmt.Errorf("verify backup: %w", errors.Join(ctx.Err(), tx.store.Save(tx.run)))
	}

	return nil
}

// quiescedState is the status every target must keep during a backup.
func quiescedState(target journal.Target) string {
	if target.Before == running {
		return exited
	}

	return target.Before
}

// release applies an operator's decision to stop managing targets. Their
// dependents no longer wait for them, and their containers stay as they are.
func (tx transaction) release(ctx context.Context, override Override) error {
	names := override.Release
	if len(names) == 0 {
		return nil
	}

	targets := tx.targets()

	for _, name := range names {
		target, ok := targets[name]
		if !ok || target.Before != running {
			return fmt.Errorf("%w: %q", errRelease, name)
		}

		// Releasing a dependency also unblocks its clients. A delayed stop
		// could otherwise take the database down after recovery went idle.
		if override.SettledAt == "" && (target.Step == journal.Stopping || target.Step == journal.Starting) {
			err := tx.runtime.AwaitSettled(ctx, target.ContainerID, target.Step, target.StartObservation)

			refused := target.Step == journal.Starting && errors.Is(err, plan.ErrRefused)
			if err != nil && !errors.Is(err, plan.ErrGone) && !refused {
				return fmt.Errorf("release %q: %w: %w", name, errUnsettled, err)
			}
		}
	}

	for _, name := range names {
		targets[name].Step = journal.Released
	}

	return nil
}

// The operator confirmed only that there are no requests in flight.
// The normal resume path must still inspect the exact IDs and readiness.
func settlePrevious(run *journal.Run) {
	for i := range run.Targets {
		target := &run.Targets[i]
		switch target.Step {
		case journal.Stopping:
			target.Step = journal.Stopped
		case journal.Starting:
			target.Step = journal.Started
		}
	}
}

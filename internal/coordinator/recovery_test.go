package coordinator_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

func TestEndBeforeVerification(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Begin(t.Context(), cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// Even a second disconnected end must leave the check unstarted.
	for range 2 {
		if err := manager.End(ctx, cfg.StateDir, "daily", testTicket); !errors.Is(err, context.Canceled) {
			t.Fatalf("end after disconnect: %v", err)
		}

		run := readRun(t, cfg.StateDir)
		if run.Phase != journal.BackupEnded || run.Warning() != "" || len(fake.actions) != 3 {
			t.Fatalf("unexpected end state: %+v, actions %v", run, fake.actions)
		}
	}

	// The hook owner is still running. A fresh worker must restore all
	// three stopped services and leave a clean receipt for the retry.
	fresh := coordinator.Coordinator{Runtime: fake}
	if err := fresh.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)

	if err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	if len(fake.actions) != 6 || fake.states[testID("web")].Status != "running" {
		t.Fatalf("unexpected recovery actions: %v", fake.actions)
	}
}

func TestReleaseBeforeVerification(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := begin(t, cfg, fake)
	manager := coordinator.Coordinator{Runtime: fake}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	override := coordinator.Override{Release: []string{"other"}}
	if err := manager.FinishWith(ctx, cfg.StateDir, id, override); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted manual recovery: %v", err)
	}

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)

	if !slices.Equal(fake.actions[3:], []string{"start " + testID("db"), "start " + testID("web")}) {
		t.Fatalf("lost release after confirmed end: %v", fake.actions)
	}
}

func TestEndInterruptedBeforeResume(t *testing.T) {
	t.Parallel()

	for _, interrupt := range []string{"crash", "cancel"} {
		t.Run(interrupt, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)

			manager := coordinator.Coordinator{Runtime: fake}
			if _, err := manager.Begin(t.Context(), cfg, "daily", testTicket); err != nil {
				t.Fatal(err)
			}

			interruptVerification(t, fake, cfg.StateDir, interrupt)

			run := readRun(t, cfg.StateDir)
			if run.Phase != journal.Verifying || len(fake.actions) != 3 {
				t.Fatalf("interrupted end: %+v, actions %v", run, fake.actions)
			}

			// A live owner must not block a confirmed end. Detect a change on
			// the next pass and retain the result for a retry of the lost reply.
			fake.states[testID("manual")].Status = "running"

			var warning *coordinator.InconsistencyError
			if err := manager.Recover(t.Context(), cfg.StateDir); !errors.As(err, &warning) ||
				!strings.Contains(warning.Warning, "manual changed during the backup") {
				t.Fatalf("restart: %v", err)
			}

			idle(t, cfg.StateDir)

			if err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket); !errors.Is(
				err,
				coordinator.ErrInconsistent,
			) {
				t.Fatalf("retry: %v", err)
			}

			if len(fake.actions) != 6 || fake.states[testID("web")].Status != "running" {
				t.Fatalf("unexpected recovery actions: %v", fake.actions)
			}
		})
	}
}

func interruptVerification(t *testing.T, fake *engine, dir, interrupt string) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	probe := observedEngine{fake, func(string, plan.Snapshot) {
		if interrupt == "crash" {
			panic(crashSignal{})
		}

		cancel()
	}}

	if interrupt == "crash" {
		defer func() {
			if got := recover(); got != (crashSignal{}) {
				t.Fatalf("expected simulated crash, got %v", got)
			}
		}()
	}

	manager := coordinator.Coordinator{Runtime: probe}
	if err := manager.End(ctx, dir, "daily", testTicket); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted end: %v", err)
	}
}

func TestInterruptedVerificationKeepsObservedChange(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	begin(t, cfg, fake)
	fake.states[testID("db")].Name = "old-db"

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	probe := observedEngine{fake, func(id string, _ plan.Snapshot) {
		if id == testID("db") {
			cancel()
		}
	}}

	manager := coordinator.Coordinator{Runtime: probe}
	if err := manager.End(ctx, cfg.StateDir, "daily", testTicket); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	fake.states[testID("db")].Name = "db"

	var warning *coordinator.InconsistencyError
	if err := manager.Recover(t.Context(), cfg.StateDir); !errors.As(err, &warning) ||
		warning.Warning != "db changed during the backup" {
		t.Fatalf("lost warning after cancellation: %v", err)
	}

	idle(t, cfg.StateDir)
}

// The first warning may never reach disk. Once the rename is reversed,
// a fresh inspection cannot reconstruct what the first worker saw.
func TestVerificationWriteFailure(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	if _, err := manager.Begin(t.Context(), cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	fake.states[testID("db")].Name = "renamed"

	var repair func()

	probe := observedEngine{fake, func(id string, state plan.Snapshot) {
		if id == testID("db") && state.Name == "renamed" {
			repair = blockCheckpoint(t, cfg.StateDir)
		}
	}}

	first := coordinator.Coordinator{Runtime: probe}

	err := first.End(t.Context(), cfg.StateDir, "daily", testTicket)
	if repair == nil || err == nil || errors.Is(err, coordinator.ErrInconsistent) || len(fake.actions) != 3 {
		t.Fatalf("failed checkpoint acknowledged or started services: %v, %v", err, fake.actions)
	}

	repair()

	if run := readRun(t, cfg.StateDir); run.Phase != journal.Verifying || run.Warning() != "" {
		t.Fatalf("expected only the verification marker, got %+v", run)
	}

	fake.states[testID("db")].Name = "db"

	// The daemon can finish before the client retries with its ticket.
	for _, result := range []error{
		manager.Recover(t.Context(), cfg.StateDir),
		manager.End(t.Context(), cfg.StateDir, "daily", testTicket),
	} {
		var warning *coordinator.InconsistencyError
		if !errors.As(result, &warning) || warning.Warning != "backup verification was interrupted" {
			t.Fatalf("missing interruption warning: %v", result)
		}
	}

	idle(t, cfg.StateDir)

	if len(fake.actions) != 6 || fake.states[testID("web")].Status != "running" {
		t.Fatalf("unexpected recovery actions: %v", fake.actions)
	}
}

func TestInterruptedVerificationCleanRetry(t *testing.T) {
	t.Parallel()

	for _, reason := range []string{"crash", "cancel"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)

			manager := coordinator.Coordinator{Runtime: fake}
			if _, err := manager.Begin(t.Context(), cfg, "daily", testTicket); err != nil {
				t.Fatal(err)
			}

			interruptVerification(t, fake, cfg.StateDir, reason)

			for range 2 {
				err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket)
				if !errors.Is(err, coordinator.ErrInconsistent) || len(fake.actions) != 6 {
					t.Fatalf("retry after %s: %v, actions %v", reason, err, fake.actions)
				}

				idle(t, cfg.StateDir)
			}
		})
	}
}

// After rechecking a clean snapshot, persist the interruption before
// starting any service. A fresh worker must replay the same warning.
func TestInterruptedVerificationEmptyWarning(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	begin(t, cfg, fake)
	interruptVerification(t, fake, cfg.StateDir, "crash")

	fake.onStart = func(string) error { panic(crashSignal{}) }
	manager := coordinator.Coordinator{Runtime: fake}

	err := catchCrash(func() error { return manager.Recover(t.Context(), cfg.StateDir) })
	if !errors.Is(err, errCrashed) {
		t.Fatalf("expected interruption during resume: %v", err)
	}

	run := readRun(t, cfg.StateDir)
	if run.Phase != journal.Resuming || !run.VerificationInterrupted {
		t.Fatalf("lost interruption before resume: %+v", run)
	}

	fake.onStart = nil
	fresh := coordinator.Coordinator{Runtime: fake}

	for range 2 {
		err := fresh.End(t.Context(), cfg.StateDir, "daily", testTicket)

		var warning *coordinator.InconsistencyError
		if !errors.As(err, &warning) || warning.Warning != "backup verification was interrupted" {
			t.Fatalf("interrupted verification acknowledged as clean: %v", err)
		}

		idle(t, cfg.StateDir)
	}
}

func TestRenameDuringPrerequisiteCheck(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	begin(t, cfg, fake)
	probe := observedEngine{fake, func(id string, _ plan.Snapshot) {
		if id == testID("db") && fake.states[testID("other")].Status == "running" {
			fake.states[testID("web")].Name = "old-web"
		}
	}}

	manager := coordinator.Coordinator{Runtime: probe}
	err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket)

	if err == nil || slices.Contains(fake.actions, "start "+testID("web")) {
		t.Fatalf("unexpected recovery after rename: %v, %v", err, fake.actions)
	}
}

func TestDependencyLostWhileInspectingClient(t *testing.T) {
	t.Parallel()

	for _, status := range []string{"exited", "running"} {
		t.Run(status, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)
			begin(t, cfg, fake)
			probe := observedEngine{fake, func(id string, state plan.Snapshot) {
				if id == testID("web") && state.Status == status && fake.states[testID("other")].Status == "running" {
					fake.states[testID("db")].Status = "exited"
				}
			}}

			manager := coordinator.Coordinator{Runtime: probe}
			if err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket); err == nil {
				t.Fatal("declared recovery complete with a stopped database")
			}

			if status == "exited" && slices.Contains(fake.actions, "start "+testID("web")) {
				t.Fatalf("started client with a stopped database: %v", fake.actions)
			}

			if pending := readRun(t, cfg.StateDir).Pending(); !slices.Equal(pending, []string{"db", "web"}) {
				t.Fatalf("unexpected pending targets: %v", pending)
			}
		})
	}
}

func TestRenamedContainerNeedsReview(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := begin(t, cfg, fake)
	fake.states[testID("db")].Name = "old-db"
	fake.states["new-id"] = &plan.Snapshot{ID: "new-id", Name: "db", Status: "running"}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket); err == nil {
		t.Fatal("resumed renamed database")
	}

	run := readRun(t, cfg.StateDir)
	if run.Phase != journal.Resuming || run.Warning() == "" ||
		!slices.Equal(fake.actions[3:], []string{"start " + testID("other")}) {
		t.Fatalf("expected database and client to remain stopped: %+v, %v", run, fake.actions)
	}

	override := coordinator.Override{Release: []string{"db"}}
	if err := manager.FinishWith(t.Context(), cfg.StateDir, id, override); !errors.Is(
		err,
		coordinator.ErrInconsistent,
	) {
		t.Fatalf("manual release: %v", err)
	}

	if !slices.Equal(fake.actions[4:], []string{"start " + testID("web")}) {
		t.Fatalf("unexpected recovery actions: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestReleaseRequiresSettledRequest(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.onStop = func(id string) error {
		if id == testID("db") {
			fake.unsettled = id
			fake.states[id].Status = "running"

			return errUnavailable
		}

		return nil
	}
	manager := coordinator.Coordinator{Runtime: fake}

	id, err := manager.Begin(t.Context(), cfg, "daily", testTicket)
	if !errors.Is(err, errUnavailable) {
		t.Fatal(err)
	}

	before := slices.Clone(fake.actions)

	override := coordinator.Override{Release: []string{"db"}}
	if err := manager.FinishWith(t.Context(), cfg.StateDir, id, override); !errors.Is(err, errUnavailable) {
		t.Fatalf("released an unresolved stop: %v", err)
	}

	if run := readRun(t, cfg.StateDir); run.Targets[0].Step != journal.Stopping || !slices.Equal(fake.actions, before) {
		t.Fatalf("lost intent: %+v, %v", run, fake.actions)
	}

	override.SettledAt = readRun(t, cfg.StateDir).ActionRef()
	if err := manager.FinishWith(t.Context(), cfg.StateDir, id, override); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)
}

func TestStaleRecoveryConfirmation(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := begin(t, cfg, fake)
	manager := coordinator.Coordinator{Runtime: fake}

	for _, mutate := range []func(*journal.Run){
		func(r *journal.Run) { r.Phase = journal.Preparing },
		func(r *journal.Run) { r.Attempts-- },
	} {
		seen := readRun(t, cfg.StateDir)
		mutate(seen)

		override := coordinator.Override{Observed: seen}
		if err := manager.FinishWith(t.Context(), cfg.StateDir, id, override); !errors.Is(err, coordinator.ErrChanged) {
			t.Fatalf("stale confirmation: %v", err)
		}

		if run := readRun(t, cfg.StateDir); run.Phase != journal.BackingUp || run.Attempts != 3 ||
			len(fake.actions) != 3 {
			t.Fatalf("unexpected changes: %+v, %v", run, fake.actions)
		}
	}
}

type timedEngine struct {
	*engine

	timeout, remaining time.Duration
}

func (e *timedEngine) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	time.Sleep(6 * time.Second)

	return e.engine.Inspect(ctx, id)
}

func (e *timedEngine) Stop(ctx context.Context, id string, timeout time.Duration) error {
	deadline, _ := ctx.Deadline()
	e.timeout, e.remaining = timeout, time.Until(deadline)

	return e.engine.Stop(ctx, id, timeout)
}

func TestSlowPreflightPreservesStopTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg, fake := scenario(t)
		fake.states[testID("manual")].Status = "running"
		spec := cfg.Targets["manual"]
		spec.StopTimeout = 5 * time.Second
		cfg.Targets["manual"] = spec
		probe := &timedEngine{engine: fake}
		manager := coordinator.Coordinator{Runtime: probe}

		if _, err := manager.Begin(t.Context(), cfg, "single", testTicket); err != nil {
			t.Fatal(err)
		}

		if probe.timeout != spec.StopTimeout || probe.remaining <= spec.StopTimeout {
			t.Fatalf("timeout %v, remaining budget %v", probe.timeout, probe.remaining)
		}
	})
}

// A repeated verification merges findings instead of repeating them, and
// persists a new finding even when an earlier pass already left a warning.
func TestRepeatedVerificationMergesWarning(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	begin(t, cfg, fake)
	fake.states[testID("web")].StartedAt = "2026-01-01T00:00:05Z"

	interrupt := func(target string, stop func()) observedEngine {
		return observedEngine{fake, func(id string, _ plan.Snapshot) {
			if id == target {
				stop()
			}
		}}
	}

	// The first pass cannot inspect db and sees a change to web.
	database := fake.states[testID("db")]
	delete(fake.states, testID("db"))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	first := coordinator.Coordinator{Runtime: interrupt(testID("web"), cancel)}
	if err := first.End(ctx, cfg.StateDir, "daily", testTicket); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	run := readRun(t, cfg.StateDir)
	if run.Targets[0].Finding != journal.Unverified || run.Targets[1].Finding != journal.Changed {
		t.Fatalf("first pass findings: %v", run.Targets)
	}

	// The next pass confirms db changed. A failed web inspection cannot
	// weaken its previous finding. Crash after observing a third change.
	fake.states[testID("db")] = database
	database.Name = "old-db"
	web := fake.states[testID("web")]
	delete(fake.states, testID("web"))
	fake.states[testID("other")].StartedAt = "2026-01-01T00:00:06Z"

	probe := interrupt(testID("manual"), func() { panic(crashSignal{}) })
	second := coordinator.Coordinator{Runtime: probe}

	err := catchCrash(func() error { return second.Recover(t.Context(), cfg.StateDir) })
	if !errors.Is(err, errCrashed) {
		t.Fatalf("expected simulated crash, got %v", err)
	}

	const want = "db, web, other changed during the backup"
	if got := readRun(t, cfg.StateDir).Warning(); got != want {
		t.Fatalf("persisted warning = %q, want %q", got, want)
	}

	database.Name = "db"
	fake.states[testID("web")] = web

	fresh := coordinator.Coordinator{Runtime: fake}
	for _, result := range []error{
		fresh.Recover(t.Context(), cfg.StateDir),
		fresh.End(t.Context(), cfg.StateDir, "daily", testTicket),
	} {
		var warning *coordinator.InconsistencyError
		if !errors.As(result, &warning) || warning.Warning != want {
			t.Fatalf("recovery or replay = %v, want %q", result, want)
		}
	}
}

// A verification that inspected every target is complete even if the caller
// disconnects right after the last inspection. A retry must not report it
// as interrupted.
func TestCompletedVerificationIsNotInterrupted(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	if _, err := manager.Begin(t.Context(), cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// manual is the last target the consistency check inspects.
	probe := observedEngine{fake, func(id string, _ plan.Snapshot) {
		if id == testID("manual") {
			cancel()
		}
	}}

	first := coordinator.Coordinator{Runtime: probe}
	if err := first.End(ctx, cfg.StateDir, "daily", testTicket); !errors.Is(err, context.Canceled) {
		t.Fatalf("end after cancellation: %v", err)
	}

	if run := readRun(t, cfg.StateDir); run.Phase != journal.Resuming || run.Warning() != "" || len(fake.actions) != 3 {
		t.Fatalf("unexpected completed check: %+v, actions %v", run, fake.actions)
	}

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatalf("complete verification reported as %v", err)
	}

	idle(t, cfg.StateDir)
}

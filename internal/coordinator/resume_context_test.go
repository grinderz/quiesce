package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

func TestCancelledEndRetry(t *testing.T) {
	t.Parallel()

	for _, stage := range []string{"before retry", "waiting for readiness", "final check", "before receipt"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { checkCancelledEndRetry(t, stage) })
		})
	}
}

func checkCancelledEndRetry(t *testing.T, stage string) {
	t.Helper()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	if _, err := manager.Begin(t.Context(), cfg, "daily", "ticket"); err != nil {
		t.Fatal(err)
	}

	end := func(ctx context.Context) error { return manager.End(ctx, cfg.StateDir, "daily", "ticket") }

	// The first end sees a real service failure after the backup finished.
	other := fake.states[testID("other")]
	fake.onStart = func(id string) error {
		if id == testID("web") {
			other.Name = "old"
		}

		return nil
	}

	if err := end(t.Context()); err == nil {
		t.Fatal("acknowledged a renamed container")
	}

	previous := readRun(t, cfg.StateDir).Error
	if !strings.Contains(previous, "other") {
		t.Fatalf("missing service error: %q", previous)
	}

	other.Name = "other"
	database := fake.states[testID("db")]

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	switch stage {
	case "before retry":
		cancel()
	case "waiting for readiness":
		database.Health = "starting"

		time.AfterFunc(200*time.Millisecond, cancel)
	case "final check", "before receipt":
		// Interrupt either the first read or the last read of the three
		// active services, regardless of the order of the final checks.
		seen := make(map[string]bool)
		manager.Runtime = observedEngine{fake, func(id string, _ plan.Snapshot) {
			if len(readRun(t, cfg.StateDir).Pending()) != 0 {
				return
			}

			seen[id] = true
			if stage == "final check" || len(seen) == 3 {
				cancel()
			}
		}}
	}

	if err := end(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled retry returned %v", err)
	}

	if run := readRun(t, cfg.StateDir); run.Phase != journal.Resuming || run.Error != previous {
		t.Fatalf("cancelled retry changed %q to %q in phase %s", previous, run.Error, run.Phase)
	}

	// A later service failure must still replace the previous diagnosis.
	manager.Runtime = fake
	database.Health, database.Name = "healthy", "renamed"

	if err := end(t.Context()); err == nil || !strings.Contains(readRun(t, cfg.StateDir).Error, "db") {
		t.Fatalf("new database failure missing from status, end returned %v", err)
	}

	database.Name = "db"

	if err := end(t.Context()); err != nil || len(fake.actions) != 6 {
		t.Fatalf("retry after repair: %v, actions %v", err, fake.actions)
	}

	idle(t, cfg.StateDir)
}

// The HTTP transport can return context.Cause on a blocked Docker read.
type causeEngine struct {
	*engine

	final bool
}

func (e causeEngine) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	// Only the final sweep inspects other after the web service starts.
	if (!e.final && id == testID("db") && e.states[id].Status == "running") ||
		(e.final && id == testID("other") && e.states[testID("web")].Status == "running") {
		<-ctx.Done()

		return plan.Snapshot{}, fmt.Errorf("inspect %s: %w", id, context.Cause(ctx))
	}

	return e.engine.Inspect(ctx, id)
}

type deadlineCase struct {
	name        string
	callerLimit time.Duration
	cause       error
	blockRead   string
	wantStatus  string
}

func TestResumeDeadlines(t *testing.T) {
	t.Parallel()

	const short = 200 * time.Millisecond

	for _, tc := range []deadlineCase{
		{"caller while waiting", short, nil, "", ""},
		{"caller during inspect", short, errors.New("hook expired"), "restore", ""},
		{"caller during final inspect", short, errors.New("hook expired"), "final", ""},
		{"target during inspect", time.Minute, nil, "restore", "db did not become healthy within 5s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, tc.exercise)
		})
	}
}

func (tc deadlineCase) exercise(t *testing.T) {
	t.Helper()

	cfg, fake := scenario(t)
	if tc.blockRead != "final" {
		// No independent branch may supply a second deadline error.
		fake.states[testID("other")].Status = "exited"
		fake.states[testID("db")].Health = "starting"
	}

	begin(t, cfg, fake)
	manager := coordinator.Coordinator{Runtime: fake}

	if tc.blockRead != "" {
		manager.Runtime = causeEngine{engine: fake, final: tc.blockRead == "final"}
	}

	ctx, cancel := context.WithTimeoutCause(t.Context(), tc.callerLimit, tc.cause)
	defer cancel()

	start := time.Now()

	err := manager.End(ctx, cfg.StateDir, "daily", testTicket)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != min(tc.callerLimit, 5*time.Second) {
		t.Errorf("deadline: %v after %v", err, time.Since(start))
	}

	if run := readRun(t, cfg.StateDir); run.Phase != journal.Resuming || run.Error != tc.wantStatus {
		t.Fatalf("deadline reported as %q in phase %s", run.Error, run.Phase)
	}

	manager.Runtime = fake
	fake.states[testID("db")].Health = "healthy"

	err = manager.Recover(t.Context(), cfg.StateDir)
	if err != nil || countActions(fake.actions, "start "+testID("db")) != 1 {
		t.Fatalf("recovery after interruption: %v, actions %v", err, fake.actions)
	}

	idle(t, cfg.StateDir)
}

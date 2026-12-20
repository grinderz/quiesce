package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

func TestPrerequisiteLostDuringResume(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		change func(*plan.Snapshot)
	}{
		{"unhealthy", func(db *plan.Snapshot) { db.Health = "unhealthy" }},
		{"manually stopped", func(db *plan.Snapshot) { db.Status = "exited" }},
		{"replaced", func(db *plan.Snapshot) { db.ID = "replacement" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkPrerequisiteLoss(t, tc.change)
		})
	}
}

func checkPrerequisiteLoss(t *testing.T, change func(*plan.Snapshot)) {
	t.Helper()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	database := fake.states["id-db"]
	fake.onStart = func(id string) error {
		if id == "id-other" {
			change(database)
		}

		return nil
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.Finish(t.Context(), cfg.StateDir, id); err == nil {
		t.Fatal("started dependent with a failed prerequisite")
	}

	run := readRun(t, cfg.StateDir)
	if !slices.Equal(run.Pending(), []string{"db", "web"}) || !strings.Contains(run.Error, "db") {
		t.Fatalf("lost prerequisite not recorded: %+v", run)
	}

	// A database stopped after reaching readiness must remain stopped
	// until the operator explicitly brings it back.
	if database.Status == "exited" {
		if err := manager.Recover(t.Context(), cfg.StateDir); err == nil || database.Status != "exited" {
			t.Fatalf("manual stop overridden: %v, %v", err, fake.actions)
		}
	}

	database.ID, database.Status, database.Health = "id-db", "running", "healthy"

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	want := []string{"start id-db", "start id-other", "start id-web"}
	if !slices.Equal(fake.actions[3:], want) {
		t.Errorf("unexpected restarts: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestIndependentTargetLostBeforeCompletion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		change func(*plan.Snapshot)
	}{
		{"exited", func(state *plan.Snapshot) { state.Status = "exited" }},
		{"unhealthy", func(state *plan.Snapshot) { state.Health = "unhealthy" }},
		{"renamed", func(state *plan.Snapshot) { state.Name = "old" }},
		{"replaced", func(state *plan.Snapshot) { state.ID = "replacement" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkIndependentLoss(t, tc.change)
		})
	}
}

func checkIndependentLoss(t *testing.T, change func(*plan.Snapshot)) {
	t.Helper()
	cfg, fake := scenario(t)
	spec := cfg.Targets["other"]
	spec.Ready = "healthy"
	cfg.Targets["other"] = spec
	manager := coordinator.Coordinator{Runtime: fake}
	other := fake.states["id-other"]
	original := *other

	if _, err := manager.Begin(t.Context(), cfg, "daily", "ticket"); err != nil {
		t.Fatal(err)
	}

	fake.onStart = func(id string) error {
		if id == "id-web" {
			if readRun(t, cfg.StateDir).Targets[2].Step != journal.Ready {
				t.Fatal("expected the independent target to be ready first")
			}

			change(other)
		}

		return nil
	}

	end := func() error { return manager.End(t.Context(), cfg.StateDir, "daily", "ticket") }
	if err := end(); err == nil {
		t.Fatal("acknowledged recovery after losing an independent target")
	}

	run := readRun(t, cfg.StateDir)
	if run.Phase != journal.Resuming || !slices.Equal(run.Pending(), []string{"other"}) ||
		!strings.Contains(run.Error, "other") {
		t.Fatalf("lost target missing from status: %+v", run)
	}

	// A service that was ready could have been stopped manually.
	if other.Status == "exited" && end() == nil {
		t.Fatal("retry acknowledged a stopped target")
	}

	*other = original

	if err := end(); err != nil || len(fake.actions) != 6 {
		t.Fatalf("retry after repair: %v, actions %v", err, fake.actions)
	}

	idle(t, cfg.StateDir)
}

// A failed inspection during the final check proves nothing about the
// service. Recovery stays incomplete, but status must not report a loss.
func TestTransientErrorBeforeCompletion(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	other := fake.states["id-other"]

	// Only the final check inspects other after web has started.
	fake.onStart = func(id string) error {
		if id == "id-web" {
			delete(fake.states, "id-other")
		}

		return nil
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.Finish(t.Context(), cfg.StateDir, id); !errors.Is(err, errUnavailable) {
		t.Fatalf("final check with Docker unavailable = %v", err)
	}

	run := readRun(t, cfg.StateDir)
	if run.Phase != journal.Resuming || run.Targets[2].Step != journal.Ready || run.Error != "" {
		t.Fatalf("transient error recorded as a lost service: %+v", run)
	}

	fake.states["id-other"] = other
	fake.onStart = nil

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	if starts := countActions(fake.actions, "start id-other"); starts != 1 {
		t.Errorf("a transient error caused another start: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

// slowEngine times out the Docker reads of one container, as a busy
// Docker Engine would, long before the readiness timeout expires.
type slowEngine struct {
	*engine

	id    string
	armed bool
}

func (e *slowEngine) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	if e.armed && id == e.id {
		return plan.Snapshot{}, fmt.Errorf("inspect container: %w", context.DeadlineExceeded)
	}

	return e.engine.Inspect(ctx, id)
}

func TestReadTimeoutIsNotReadinessTimeout(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	probe := &slowEngine{engine: fake, id: "id-db"}

	fake.onStart = func(id string) error {
		probe.armed = probe.armed || id == "id-db"
		return nil
	}

	if err := (coordinator.Coordinator{Runtime: probe}).Finish(t.Context(), cfg.StateDir, id); err == nil {
		t.Fatal("recovery succeeded without reading the database")
	}

	if got := readRun(t, cfg.StateDir).Error; got != "db could not be restored" {
		t.Errorf("Docker read timeout reported as %q", got)
	}
}

// Observe the journal between a confirmed runtime change and its next inspection.
type observedEngine struct {
	*engine

	onInspect func(string, plan.Snapshot)
}

func (e observedEngine) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	state, err := e.engine.Inspect(ctx, id)
	if err == nil {
		e.onInspect(id, state)
	}

	return state, err
}

func TestExitBeforeReadyCanRetry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		reply error
	}{
		{"start confirmed", nil},
		{"lost reply settled", errUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				checkExitBeforeReady(t, tc.reply)
			})
		})
	}
}

func checkExitBeforeReady(t *testing.T, reply error) {
	t.Helper()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	database := fake.states["id-db"]
	database.Health = "starting"
	fake.onStart = func(id string) error {
		if id == "id-db" {
			return reply
		}

		return nil
	}

	probe := observedEngine{fake, func(id string, state plan.Snapshot) {
		if id == "id-db" && state.Status == "running" {
			if step := readRun(t, cfg.StateDir).Targets[0].Step; step != journal.Started {
				t.Fatalf("start acknowledgement not durable before readiness: %s", step)
			}

			database.Status = "exited"
		}
	}}

	if err := (coordinator.Coordinator{Runtime: probe}).Finish(t.Context(), cfg.StateDir, id); err == nil {
		t.Fatal("accepted database exit during readiness")
	}

	run := readRun(t, cfg.StateDir)
	if run.Targets[0].Step != journal.Started || !slices.Equal(run.Pending(), []string{"db", "web"}) {
		t.Fatalf("missing retryable start: %+v", run)
	}

	// A confirmed start no longer needs proof about a past request.
	fake.unsettled = "id-db"
	fake.onStart = nil
	database.Health = "healthy"

	if err := (coordinator.Coordinator{Runtime: fake}).Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	want := []string{"start id-db", "start id-other", "start id-db", "start id-web"}
	if !slices.Equal(fake.actions[3:], want) {
		t.Errorf("unexpected recovery %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestRecoveredIntentIsCheckpointed(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		step, settled string
	}{
		{journal.Stopping, journal.Stopped},
		{journal.Starting, journal.Started},
	} {
		t.Run(tc.step, func(t *testing.T) {
			t.Parallel()
			checkRecoveredIntent(t, tc.step, tc.settled)
		})
	}
}

func checkRecoveredIntent(t *testing.T, intent, settled string) {
	t.Helper()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	interrupt := func(id string) error {
		if id == "id-db" {
			fake.unsettled = id
			return errUnavailable
		}

		return nil
	}

	if intent == journal.Stopping {
		fake.onStop = interrupt

		if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Command); !errors.Is(err, errUnavailable) {
			t.Fatalf("preparation error: %v", err)
		}
	} else {
		id := prepare(t, cfg, fake, coordinator.Command)
		fake.onStart = interrupt

		if err := manager.Finish(t.Context(), cfg.StateDir, id); !errors.Is(err, errUnavailable) {
			t.Fatalf("resume error: %v", err)
		}
	}

	if step := readRun(t, cfg.StateDir).Targets[0].Step; step != intent {
		t.Fatalf("lost unresolved intent: %q", step)
	}

	fake.unsettled, fake.onStart = "", nil
	observed := false
	probe := observedEngine{fake, func(id string, _ plan.Snapshot) {
		if id == "id-db" && !observed {
			observed = true

			if got := readRun(t, cfg.StateDir).Targets[0].Step; got != settled {
				t.Errorf("recorded step %q, want %q", got, settled)
			}
		}
	}}

	if err := (coordinator.Coordinator{Runtime: probe}).Recover(t.Context(), cfg.StateDir); err != nil || !observed {
		t.Fatalf("recovery failed, error %v, observed=%t", err, observed)
	}

	idle(t, cfg.StateDir)
}

// Block publication without losing the last durable record. A directory
// at the destination also works when the tests run as root.
func blockCheckpoint(t *testing.T, dir string) func() {
	t.Helper()

	active := filepath.Join(dir, "active.json")
	if err := os.Rename(active, active+".saved"); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(active, 0o700); err != nil {
		t.Fatal(err)
	}

	return func() {
		t.Helper()

		if err := os.Remove(active); err != nil {
			t.Fatal(err)
		}

		if err := os.Rename(active+".saved", active); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStartCheckpointFailureStopsRecovery(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)

	fake.onStart = func(id string) error {
		if id == "id-db" {
			// Simulate a broken journal destination after the engine accepted
			// the first start. No further changes may be dispatched.
			t.Cleanup(blockCheckpoint(t, cfg.StateDir))
		}

		return nil
	}

	err := (coordinator.Coordinator{Runtime: fake}).Finish(t.Context(), cfg.StateDir, id)
	if err == nil || !slices.Equal(fake.actions[3:], []string{"start id-db"}) {
		t.Fatalf("recovery continued after a failed checkpoint: %v, %v", err, fake.actions)
	}
}

func TestCancelledBeforeStartKeepsRetryableStep(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// The first inspection belongs to the consistency check before resume.
	inspections := 0
	probe := observedEngine{fake, func(id string, _ plan.Snapshot) {
		if id == "id-db" {
			if inspections++; inspections == 2 {
				cancel()
			}
		}
	}}

	if err := (coordinator.Coordinator{Runtime: probe}).Finish(ctx, cfg.StateDir, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}

	run := readRun(t, cfg.StateDir)
	if run.Error != "" {
		t.Errorf("cancellation reported as a service failure: %q", run.Error)
	}

	step := run.Targets[0].Step
	if step != journal.Stopped || len(fake.actions) != 3 {
		t.Fatalf("undispatched start became ambiguous: %s, %v", step, fake.actions)
	}

	fake.unsettled = "id-db"
	if err := (coordinator.Coordinator{Runtime: fake}).Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)
}

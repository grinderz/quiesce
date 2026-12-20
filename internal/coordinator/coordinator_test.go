package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

var errUnavailable = errors.New("private runtime diagnostic")

type engine struct {
	states    map[string]*plan.Snapshot
	removed   map[string]bool
	actions   []string
	onStop    func(string) error
	onStart   func(string) error
	unsettled string
	// rolledBack names a container whose start Docker answered and undid.
	rolledBack string
}

func (e *engine) Resolve(ctx context.Context, sel config.Selector) (plan.Snapshot, error) {
	return e.Inspect(ctx, "id-"+*sel.Container)
}

func (e *engine) Inspect(_ context.Context, id string) (plan.Snapshot, error) {
	if e.removed[id] {
		return plan.Snapshot{}, fmt.Errorf("%w: %s", plan.ErrGone, id)
	}

	state := e.states[id]
	if state == nil {
		return plan.Snapshot{}, errUnavailable
	}

	return *state, nil
}

func (e *engine) AwaitSettled(_ context.Context, id, step string, _ journal.StartObservation) error {
	if e.rolledBack == id && step == journal.Starting {
		return fmt.Errorf("%w: port is already allocated", plan.ErrRefused)
	}

	if e.unsettled == id {
		return errUnavailable
	}

	return nil
}

func (e *engine) Stop(_ context.Context, id string, _ time.Duration) error {
	e.actions = append(e.actions, "stop "+id)

	e.states[id].Status = "exited"
	if e.onStop != nil {
		return e.onStop(id)
	}

	return nil
}

func (e *engine) Start(_ context.Context, id string) error {
	e.actions = append(e.actions, "start "+id)

	e.states[id].Status = "running"
	if e.onStart != nil {
		return e.onStart(id)
	}

	return nil
}

func scenario(t *testing.T) (*config.Config, *engine) {
	t.Helper()

	const spec = `version: 1
defaults: {ready_timeout: 5s}
targets:
  db: {docker: {container: db}, ready: healthy}
  web: {docker: {container: web}, requires: [db]}
  other: {docker: {container: other}, exit_codes: [0, 143]}
  manual: {docker: {container: manual}}
plans:
  daily:
    targets: [db, web, other, manual]
    hook_owner: {docker: {container: backup}}
  single: {targets: [manual]}
`

	cfg, err := config.Decode(strings.NewReader(spec))
	if err != nil {
		t.Fatal(err)
	}

	cfg.StateDir = t.TempDir()

	runtime := &engine{states: map[string]*plan.Snapshot{}}

	for _, name := range []string{"db", "web", "other", "manual", "backup"} {
		id := "id-" + name
		runtime.states[id] = &plan.Snapshot{
			ID: id, Name: name, Status: "running", Health: "healthy", HasHealthcheck: true, StartedAt: "2026-01-01T00:00:00Z",
		}
	}

	runtime.states["id-manual"].Status = "exited"

	return cfg, runtime
}

func prepare(t *testing.T, cfg *config.Config, fake *engine, mode coordinator.Mode) string {
	t.Helper()

	id, err := (coordinator.Coordinator{Runtime: fake}).Prepare(t.Context(), cfg, "daily", mode)
	if err != nil || id == "" {
		t.Fatalf("Prepare() = %q, %v", id, err)
	}

	return id
}

func readRun(t *testing.T, dir string) *journal.Run {
	t.Helper()

	run, err := journal.Read(dir)
	if err != nil {
		t.Fatal(err)
	}

	return run
}

func idle(t *testing.T, dir string) {
	t.Helper()

	if _, err := journal.Read(dir); !errors.Is(err, journal.ErrIdle) {
		t.Fatalf("want idle journal, got %v", err)
	}
}

func TestReservation(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.states["id-other"].ExitCode = 143
	id := prepare(t, cfg, fake, coordinator.Command)

	current := readRun(t, cfg.StateDir)
	if current.Phase != journal.BackingUp || current.RunID != id || current.Owner != nil ||
		current.Targets[2].ExitCode == nil || *current.Targets[2].ExitCode != 143 {
		t.Fatalf("unexpected reservation: %+v", current)
	}

	next := coordinator.Coordinator{Runtime: fake}
	if _, err := next.Prepare(t.Context(), cfg, "single", coordinator.Command); !errors.Is(err, coordinator.ErrActive) {
		t.Fatalf("second plan: %v", err)
	}

	for _, stale := range []string{"", "wrong"} {
		if err := next.Finish(t.Context(), cfg.StateDir, stale); !errors.Is(err, coordinator.ErrRunID) {
			t.Errorf("wrong ID: %v", err)
		}
	}

	if err := next.Recover(t.Context(), cfg.StateDir); !errors.Is(err, coordinator.ErrUnconfirmed) {
		t.Errorf("missing confirmation: %v", err)
	}

	if got := readRun(t, cfg.StateDir); got.Phase != journal.BackingUp || got.Error == "" || len(fake.actions) != 3 {
		t.Fatalf("released reservation or restarted early: %+v %v", got, fake.actions)
	}

	// Recovery must use the recorded IDs, order and readiness policy.
	clear(cfg.Targets)
	clear(cfg.Plans)

	if err := next.Finish(t.Context(), cfg.StateDir, id); err != nil {
		t.Fatal(err)
	}

	want := []string{"stop id-other", "stop id-web", "stop id-db", "start id-db", "start id-other", "start id-web"}
	if !slices.Equal(fake.actions, want) {
		t.Errorf("actions = %v, want %v", fake.actions, want)
	}

	idle(t, cfg.StateDir)
}

func TestOwnerRecovery(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		change func(*engine)
		ended  bool
	}{
		{"still running", func(*engine) {}, false},
		{"unreachable", func(fake *engine) { delete(fake.states, "id-backup") }, false},
		{"replaced", func(fake *engine) { fake.states["id-backup"].ID = "new-id" }, false},
		{"uncertain state", func(fake *engine) { fake.states["id-backup"].Status = "restarting" }, false},
		{"unknown lifetime", func(fake *engine) { fake.states["id-backup"].StartedAt = "" }, false},
		{"older lifetime", func(fake *engine) { fake.states["id-backup"].StartedAt = "2025-01-01T00:00:00Z" }, false},
		{"restarted", func(fake *engine) { fake.states["id-backup"].StartedAt = "2026-01-01T00:00:01Z" }, true},
		{"exited", func(fake *engine) { fake.states["id-backup"].Status = "exited" }, true},
		{"removed", func(fake *engine) { fake.removed = map[string]bool{"id-backup": true} }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)
			prepare(t, cfg, fake, coordinator.Hooks)
			tc.change(fake)
			next := coordinator.Coordinator{Runtime: fake}

			err := next.Recover(t.Context(), cfg.StateDir)
			if tc.ended {
				if err != nil || len(fake.actions) != 6 {
					t.Fatalf("failed recovery: %v, %v", err, fake.actions)
				}

				idle(t, cfg.StateDir)

				return
			}

			if !errors.Is(err, coordinator.ErrUnconfirmed) || len(fake.actions) != 3 {
				t.Errorf("premature recovery: %v, %v", err, fake.actions)
			}

			if got := readRun(t, cfg.StateDir); got.Phase != journal.BackingUp || strings.Contains(got.Error, "private") {
				t.Errorf("unsafe public error: %v", got)
			}
		})
	}
}

func TestInterruptedResume(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg, fake := scenario(t)
		id := prepare(t, cfg, fake, coordinator.Command)
		fake.states["id-db"].Health = "starting"

		started := time.Now()
		next := coordinator.Coordinator{Runtime: fake}

		err := next.Finish(t.Context(), cfg.StateDir, id)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != 5*time.Second {
			t.Fatalf("readiness timeout: %v", err)
		}

		run := readRun(t, cfg.StateDir)
		if run.Phase != journal.Resuming || !slices.Equal(run.Pending(), []string{"db", "web"}) ||
			!strings.Contains(run.Error, "5s") || !slices.Equal(fake.actions[3:], []string{"start id-db", "start id-other"}) {
			t.Fatalf("bad partial recovery: %+v %v", run, fake.actions)
		}

		fake.states["id-db"].Health = "healthy"

		if err := next.Recover(t.Context(), cfg.StateDir); err != nil {
			t.Fatal(err)
		}

		if !slices.Equal(fake.actions[5:], []string{"start id-web"}) {
			t.Errorf("unexpected repeated starts: %v", fake.actions)
		}

		idle(t, cfg.StateDir)
	})
}

func TestReplacement(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	fake.states["id-db"].ID = "replacement"

	next := coordinator.Coordinator{Runtime: fake}
	if err := next.Finish(t.Context(), cfg.StateDir, id); err == nil {
		t.Fatal("replacement accepted")
	}

	if err := next.Recover(t.Context(), cfg.StateDir); err == nil {
		t.Fatal("retry accepted replacement")
	}

	run := readRun(t, cfg.StateDir)
	if !slices.Equal(fake.actions[3:], []string{"start id-other"}) ||
		!slices.Equal(run.Pending(), []string{"db", "web"}) ||
		!strings.Contains(run.Error, "identity changed") {
		t.Errorf("unexpected recovery: %+v %v", run, fake.actions)
	}
}

func TestFailedPreparation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		modify func(*plan.Snapshot)
	}{
		{"OOM", func(state *plan.Snapshot) { state.OOMKilled = true }},
		{"forced kill", func(state *plan.Snapshot) { state.ExitCode = 137 }},
		{"unexpected exit", func(state *plan.Snapshot) { state.ExitCode = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)
			tc.modify(fake.states["id-web"])

			manager := coordinator.Coordinator{Runtime: fake}
			if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Command); err == nil {
				t.Fatal("bad stop allowed the backup")
			}

			want := []string{"stop id-other", "stop id-web", "start id-other", "start id-web"}
			if !slices.Equal(fake.actions, want) {
				t.Errorf("rollback = %v, want %v", fake.actions, want)
			}

			idle(t, cfg.StateDir)
		})
	}
}

func TestDelayedStop(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.onStop = func(id string) error {
		fake.states[id].Status = "running"
		fake.unsettled = id

		return errUnavailable
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Command); !errors.Is(err, errUnavailable) {
		t.Fatalf("unresolved stop: %v", err)
	}

	if err := manager.Recover(t.Context(), cfg.StateDir); !errors.Is(err, errUnavailable) {
		t.Fatalf("accepted stale running state: %v", err)
	}

	if run := readRun(t, cfg.StateDir); run.Targets[2].Step != journal.Stopping || strings.Contains(run.Error, "private") {
		t.Fatalf("lost stop intent or leaked diagnostic: %+v", run)
	}

	fake.states[fake.unsettled].Status = "exited"
	fake.unsettled = ""
	fake.onStart = func(string) error { return errUnavailable } // The start succeeded, the reply was lost.

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	if want := []string{"stop id-other", "start id-other"}; !slices.Equal(fake.actions, want) {
		t.Errorf("wrong recovery %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestAllStopped(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Prepare(t.Context(), cfg, "single", coordinator.Hooks); err == nil {
		t.Fatal("missing hook owner accepted")
	}

	id, err := manager.Prepare(t.Context(), cfg, "single", coordinator.Command)
	if err != nil {
		t.Fatal(err)
	}

	if run := readRun(t, cfg.StateDir); run.Phase != journal.BackingUp || len(run.Pending()) != 0 {
		t.Fatalf("missing reservation: %+v", run)
	}

	if err := manager.Finish(t.Context(), cfg.StateDir, id); err != nil {
		t.Fatal(err)
	}

	if len(fake.actions) != 0 {
		t.Errorf("inactive target was changed: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestUnconfirmedOwnerBeforeBackup(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.onStop = func(string) error {
		fake.states["id-backup"].Status = "exited"
		return nil
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Hooks); err == nil {
		t.Fatal("disappearing owner allowed the backup")
	}

	if len(fake.actions) != 6 {
		t.Fatalf("incomplete rollback: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

var errPortTaken = fmt.Errorf("%w: port is already allocated", plan.ErrRefused)

func TestRefusedStartRetries(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)

	fake.onStart = func(id string) error {
		if id != "id-db" {
			return nil
		}

		fake.states[id].Status = "exited"

		return errPortTaken
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.Finish(t.Context(), cfg.StateDir, id); !errors.Is(err, plan.ErrRefused) {
		t.Fatalf("refused start = %v", err)
	}

	// A refused start is settled, so the next attempt may start it again.
	if run := readRun(t, cfg.StateDir); run.Targets[0].Step != journal.Stopped || run.Error == "" {
		t.Fatalf("refused start left an ambiguous intent: %+v", run.Targets[0])
	}

	fake.onStart = nil

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	if starts := slices.Collect(func(yield func(string) bool) {
		for _, action := range fake.actions {
			if action == "start id-db" && !yield(action) {
				return
			}
		}
	}); len(starts) != 2 {
		t.Errorf("expected a second start, got %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestRefusedStopRollsBack(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.onStop = func(id string) error {
		if id != "id-web" {
			return nil
		}

		fake.states[id].Status = "running"

		return fmt.Errorf("%w: permission denied", plan.ErrRefused)
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Command); !errors.Is(err, plan.ErrRefused) {
		t.Fatalf("refused stop = %v", err)
	}

	// The running web needs no start. The stopped peer is restored.
	if want := []string{"stop id-other", "stop id-web", "start id-other"}; !slices.Equal(fake.actions, want) {
		t.Errorf("rollback = %v, want %v", fake.actions, want)
	}

	idle(t, cfg.StateDir)
}

func TestRestartDuringPreparation(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	fake.onStop = func(id string) error {
		if id == "id-db" {
			fake.states["id-web"].StartedAt = "2026-01-01T00:00:05Z"
		}

		return nil
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if _, err := manager.Prepare(t.Context(), cfg, "daily", coordinator.Command); err == nil {
		t.Fatal("a restart during preparation allowed the backup")
	}

	idle(t, cfg.StateDir)
}

func TestReleaseRemovedTarget(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)
	fake.removed = map[string]bool{"id-db": true}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.Finish(t.Context(), cfg.StateDir, id); !errors.Is(err, plan.ErrGone) {
		t.Fatalf("removed prerequisite = %v", err)
	}

	for _, name := range []string{"missing", "manual"} {
		release := coordinator.Override{Release: []string{name}}
		if err := manager.FinishWith(t.Context(), cfg.StateDir, id, release); err == nil {
			t.Errorf("released %q", name)
		}
	}

	err := manager.FinishWith(t.Context(), cfg.StateDir, id, coordinator.Override{Release: []string{"db"}})

	var warning *coordinator.InconsistencyError
	if !errors.As(err, &warning) || !strings.Contains(warning.Warning, "db changed") {
		t.Fatalf("release = %v", err)
	}

	if !slices.Contains(fake.actions, "start id-web") || slices.Contains(fake.actions, "start id-db") {
		t.Errorf("unexpected release recovery: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func TestInconsistentBackup(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	const ticket = "AAAAAAAAAAAAAAAAAAAAAAAAAA"
	if _, err := manager.Begin(t.Context(), cfg, "daily", ticket); err != nil {
		t.Fatal(err)
	}

	// For example, the Docker daemon restarted a container with restart: always.
	fake.states["id-web"].Status = "running"
	fake.states["id-web"].StartedAt = "2026-01-01T00:00:05Z"

	for attempt := range 2 {
		var warning *coordinator.InconsistencyError

		err := manager.End(t.Context(), cfg.StateDir, "daily", ticket)
		if !errors.As(err, &warning) || warning.Warning != "web changed during the backup" {
			t.Fatalf("attempt %d: end = %v", attempt, err)
		}
	}

	if slices.Contains(fake.actions, "start id-web") {
		t.Errorf("restarted a running target: %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

// Docker answers a port conflict with 500 and rolls the start back. Recovery
// retries once the conflict is gone instead of waiting for a delayed start.
func TestRolledBackStartRetries(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	id := prepare(t, cfg, fake, coordinator.Command)

	fake.rolledBack = "id-db"
	fake.onStart = func(id string) error {
		if id != "id-db" {
			return nil
		}

		fake.states[id].Status = "exited"

		return errUnavailable
	}

	manager := coordinator.Coordinator{Runtime: fake}
	if err := manager.Finish(t.Context(), cfg.StateDir, id); !errors.Is(err, plan.ErrRefused) {
		t.Fatalf("rolled back start = %v", err)
	}

	run := readRun(t, cfg.StateDir)

	db := run.Targets[0]
	if db.Step != journal.Stopped || db.StartBaseline != "2026-01-01T00:00:00Z" ||
		db.StartErrorWasEmpty == nil || !*db.StartErrorWasEmpty {
		t.Fatalf("rolled back start left %+v", db)
	}

	// A crash can also leave the intent behind. Settle it the same way.
	run.Targets[0].Step = journal.Starting

	store, err := journal.Lock(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}

	if err := errors.Join(store.Save(run), store.Close()); err != nil {
		t.Fatal(err)
	}

	fake.onStart = nil

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	if starts := countActions(fake.actions, "start id-db"); starts != 2 {
		t.Errorf("expected a second start, got %v", fake.actions)
	}

	idle(t, cfg.StateDir)
}

func countActions(actions []string, want string) int {
	count := 0

	for _, action := range actions {
		if action == want {
			count++
		}
	}

	return count
}

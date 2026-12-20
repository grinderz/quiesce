package coordinator_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

type crashSignal struct{}

// The runtime keeps the container state when a coordinator disappears.
type crashRuntime struct {
	t           *testing.T
	dir, failAt string
	running     bool
	calls       []string
}

func (rt *crashRuntime) Resolve(ctx context.Context, selector config.Selector) (plan.Snapshot, error) {
	if rt.failAt == "" {
		rt.t.Fatal("recovery resolved a name instead of inspecting the recorded ID")
	}

	return rt.Inspect(ctx, "id-"+*selector.Container)
}

func (rt *crashRuntime) Inspect(_ context.Context, id string) (plan.Snapshot, error) {
	status := "exited"
	if id == "id-web" && rt.running {
		status = "running"
	}

	return plan.Snapshot{ID: id, Name: strings.TrimPrefix(id, "id-"), Status: status}, nil
}

// Fake calls have no asynchronous side effects after the simulated crash.
func (*crashRuntime) AwaitSettled(context.Context, string, string, journal.StartObservation) error {
	return nil
}

func (rt *crashRuntime) Stop(_ context.Context, id string, _ time.Duration) error {
	rt.transition(id, journal.Stopping, false)
	return nil
}

func (rt *crashRuntime) Start(_ context.Context, id string) error {
	rt.transition(id, journal.Starting, true)
	return nil
}

func (rt *crashRuntime) transition(id, step string, running bool) {
	rt.t.Helper()

	if id != "id-web" {
		rt.t.Fatalf("unexpected %s for %q", step, id)
	}

	run, err := journal.Read(rt.dir)
	if err != nil {
		rt.t.Fatal(err)
	}

	if len(run.Targets) != 2 || run.Targets[0].ContainerID != id || run.Targets[0].Step != step ||
		run.Targets[1].Step != journal.Skipped {
		rt.t.Fatalf("missing durable intent before %s: %+v", step, run.Targets)
	}

	if lock, err := journal.Lock(rt.dir); !errors.Is(err, journal.ErrBusy) {
		if err == nil {
			err = lock.Close()
		}

		rt.t.Fatalf("writer lock not held during %s: %v", step, err)
	}

	rt.calls = append(rt.calls, step)
	rt.crash("before " + step)
	rt.running = running
	rt.crash("after " + step)
}

func (rt *crashRuntime) crash(point string) {
	if rt.failAt == point {
		rt.failAt = ""

		panic(crashSignal{})
	}
}

func (rt *crashRuntime) interrupt(cfg *config.Config) {
	rt.t.Helper()

	defer func() {
		if recovered := recover(); recovered != (crashSignal{}) {
			rt.t.Fatalf("expected simulated crash, got %v", recovered)
		}
	}()

	first := coordinator.Coordinator{Runtime: rt}

	runID, err := first.Prepare(rt.t.Context(), cfg, "daily", coordinator.Command)
	if err != nil {
		rt.t.Fatal(err)
	}

	if err := first.Finish(rt.t.Context(), cfg.StateDir, runID); err != nil {
		rt.t.Fatal(err)
	}
}

func (rt *crashRuntime) recoverTwice() {
	rt.t.Helper()

	if _, err := journal.Read(rt.dir); err != nil {
		rt.t.Fatalf("journal lost after interruption: %v", err)
	}

	for range 2 {
		next := coordinator.Coordinator{Runtime: rt}
		if err := next.Recover(rt.t.Context(), rt.dir); err != nil {
			rt.t.Fatal(err)
		}

		if _, err := journal.Read(rt.dir); !errors.Is(err, journal.ErrIdle) {
			rt.t.Fatalf("journal after recovery: %v", err)
		}
	}
}

func TestRecoverCrash(t *testing.T) {
	t.Parallel()

	const input = `version: 1
targets:
  app: {docker: {container: web}}
  job: {docker: {container: dump}}
plans:
  daily: {targets: [app, job]}
`

	for _, tc := range []struct {
		point string
		want  []string
	}{
		{"before stopping", []string{journal.Stopping}},
		{"after stopping", []string{journal.Stopping, journal.Starting}},
		{"before starting", []string{journal.Stopping, journal.Starting, journal.Starting}},
		{"after starting", []string{journal.Stopping, journal.Starting}},
	} {
		t.Run(tc.point, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.Decode(strings.NewReader(input))
			if err != nil {
				t.Fatal(err)
			}

			cfg.StateDir = t.TempDir()
			engine := &crashRuntime{t: t, dir: cfg.StateDir, failAt: tc.point, running: true}

			engine.interrupt(cfg)

			engine.recoverTwice()

			if !engine.running || !slices.Equal(engine.calls, tc.want) {
				t.Errorf("running=%v, requests %v, want running with requests %v", engine.running, engine.calls, tc.want)
			}
		})
	}
}

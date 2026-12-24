package coordinator_test

import (
	"context"
	"errors"
	"slices"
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
	*engine

	t           *testing.T
	dir, failAt string
	calls       []string
}

func (rt *crashRuntime) Resolve(ctx context.Context, selector config.Selector) (plan.Snapshot, error) {
	if rt.failAt == "" {
		rt.t.Fatal("recovery resolved a name instead of inspecting the recorded ID")
	}

	return rt.engine.Resolve(ctx, selector)
}

func (rt *crashRuntime) Stop(_ context.Context, id string, _ time.Duration) error {
	rt.transition(id, journal.Stopping, "exited")
	return nil
}

func (rt *crashRuntime) Start(_ context.Context, id string) error {
	rt.transition(id, journal.Starting, "running")
	return nil
}

func (rt *crashRuntime) transition(id, step, status string) {
	rt.t.Helper()

	if id != testID("other") {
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
	rt.states[id].Status = status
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

	if _, err := first.Begin(rt.t.Context(), cfg, "daily", testTicket); err != nil {
		rt.t.Fatal(err)
	}

	if err := first.End(rt.t.Context(), cfg.StateDir, "daily", testTicket); err != nil {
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

			cfg, fake := scenario(t)
			cfg.Plans["daily"] = config.Plan{
				Targets:   []string{"other", "manual"},
				HookOwner: cfg.Plans["daily"].HookOwner,
			}
			runtime := &crashRuntime{engine: fake, t: t, dir: cfg.StateDir, failAt: tc.point}

			runtime.interrupt(cfg)
			runtime.recoverTwice()

			if got := fake.states[testID("other")].Status; got != "running" || !slices.Equal(runtime.calls, tc.want) {
				t.Errorf("state=%s, requests %v, want running with requests %v", got, runtime.calls, tc.want)
			}
		})
	}
}

package coordinator_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
)

func TestTicketRecovery(t *testing.T) {
	t.Parallel()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	const secret = "private-client-ticket"

	_, err := manager.Begin(t.Context(), cfg, "daily", "")
	if !errors.Is(err, coordinator.ErrTicket) || len(fake.actions) != 0 {
		t.Fatalf("empty ticket: %v, actions %v", err, fake.actions)
	}

	if _, err := manager.Begin(t.Context(), cfg, "daily", secret); err != nil {
		t.Fatal(err)
	}

	run := readRun(t, cfg.StateDir)
	if run.TicketHash == "" || run.TicketHash == secret || run.RunID == secret {
		t.Fatal("ticket was not protected")
	}

	if err := manager.End(t.Context(), cfg.StateDir, "daily", ""); !errors.Is(err, coordinator.ErrTicket) {
		t.Fatalf("empty end ticket: %v", err)
	}

	owner := fake.states[testID("backup")]
	delete(fake.states, testID("backup"))

	if err := manager.Recover(t.Context(), cfg.StateDir); !errors.Is(err, coordinator.ErrUnconfirmed) {
		t.Fatal(err)
	}

	if readRun(t, cfg.StateDir).Error == "" {
		t.Fatal("missing failure diagnostic")
	}

	fake.states[testID("backup")] = owner

	if err := manager.Recover(t.Context(), cfg.StateDir); !errors.Is(err, coordinator.ErrUnconfirmed) {
		t.Fatal(err)
	}

	if readRun(t, cfg.StateDir).Error != "" {
		t.Fatal("stale failure diagnostic")
	}

	owner.StartedAt = "2026-01-02T00:00:00Z"

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)

	if err := manager.End(t.Context(), cfg.StateDir, "daily", secret); err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Begin(t.Context(), cfg, "daily", secret); !errors.Is(err, coordinator.ErrTicket) {
		t.Fatalf("replayed begin: %v", err)
	}

	if _, err := manager.Begin(t.Context(), cfg, "daily", "new-secret"); err != nil {
		t.Fatal(err)
	}

	if err := manager.End(t.Context(), cfg.StateDir, "daily", secret); !errors.Is(err, coordinator.ErrTicket) {
		t.Fatalf("stale end: %v", err)
	}

	if got := readRun(t, cfg.StateDir); got.Phase != journal.BackingUp || len(fake.actions) != 9 {
		t.Fatal("active backup released")
	}

	verifyNoSecret(t, cfg.StateDir, secret)

	if err := manager.End(t.Context(), cfg.StateDir, "daily", "new-secret"); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerStartTime(t *testing.T) {
	t.Parallel()

	for _, invalid := range []string{
		"", "0001-01-01T00:00:00Z", "2026-01-01T00:00:00-24:00",
		"2026-01-01T00:00:00-00:60", "2026-01-01T1:00:00Z",
		"2026-01-01T00:00:00,1Z", "2026-01-01T00:00:00.0000000011Z",
	} {
		cfg, fake := scenario(t)
		fake.states[testID("backup")].StartedAt = invalid
		manager := coordinator.Coordinator{Runtime: fake}

		if _, err := manager.Begin(t.Context(), cfg, "daily", "secret"); err == nil || len(fake.actions) != 0 {
			t.Errorf("begin with owner start time %q: %v, actions %v", invalid, err, fake.actions)
		}
	}

	cfg, fake := scenario(t)
	begin(t, cfg, fake)
	manager := coordinator.Coordinator{Runtime: fake}
	owner := fake.states[testID("backup")]

	// Go accepts -24:00 as an offset, making the same clock reading look
	// a day later. Only a valid, later instant proves an owner restart.
	for _, stamp := range []string{"2026-01-01T00:00:00-24:00", "2026-01-01T03:00:00+03:00"} {
		owner.StartedAt = stamp
		if err := manager.Recover(t.Context(), cfg.StateDir); !errors.Is(err, coordinator.ErrUnconfirmed) {
			t.Fatalf("recovery with owner start time %q: %v", stamp, err)
		}

		if run := readRun(t, cfg.StateDir); run.Phase != journal.BackingUp || len(fake.actions) != 3 {
			t.Fatalf("premature recovery: %s, actions %v", run.Phase, fake.actions)
		}
	}

	owner.StartedAt = "2026-01-01T03:00:00.000000001+03:00"

	if err := manager.Recover(t.Context(), cfg.StateDir); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)
}

func verifyNoSecret(t *testing.T, dir, secret string) {
	t.Helper()

	for _, name := range []string{"active.json", "last-end-v2.json"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || strings.Contains(string(data), secret) || strings.Contains(string(data), "new-secret") {
			t.Fatalf("ticket disclosed in %s or read failed: %v", name, err)
		}
	}
}

func TestManualSettlement(t *testing.T) {
	t.Parallel()

	for _, step := range []string{journal.Starting, journal.Stopping} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			verifySettlement(t, step)
		})
	}
}

func verifySettlement(t *testing.T, step string) {
	t.Helper()
	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}
	id := begin(t, cfg, fake)
	run := readRun(t, cfg.StateDir)
	run.Phase = journal.Resuming
	run.Targets[0].Step = step

	fake.unsettled = testID("db")
	if step == journal.Stopping {
		fake.states[testID("db")].Status = "running"
	}

	store, err := journal.Lock(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}

	if err := errors.Join(store.Save(run), store.Close()); err != nil {
		t.Fatal(err)
	}

	confirmation := coordinator.Override{Observed: run}
	if err := manager.FinishWith(t.Context(), cfg.StateDir, id, confirmation); !errors.Is(err, errUnavailable) {
		t.Fatalf("ordinary recovery ignored uncertainty: %v", err)
	}

	settled := coordinator.Override{SettledAt: readRun(t, cfg.StateDir).ActionRef()}
	for _, stale := range []string{"", "wrong"} {
		if err := manager.FinishWith(t.Context(), cfg.StateDir, stale, settled); !errors.Is(err, coordinator.ErrRunID) {
			t.Fatalf("settled with stale ID: %v", err)
		}
	}

	if err := manager.FinishWith(t.Context(), cfg.StateDir, id, settled); err != nil {
		t.Fatal(err)
	}

	idle(t, cfg.StateDir)

	if fake.states[testID("web")].Status != "running" || fake.states[testID("manual")].Status != "exited" {
		t.Fatal("wrong manual recovery")
	}
}

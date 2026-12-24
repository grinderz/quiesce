package cli

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
)

func recoveryRun(phase, step string) *journal.Run {
	return &journal.Run{
		Version: journal.Version, RunID: "one", Plan: "daily", Phase: phase, StartedAt: time.Now(),
		Owner:      &journal.Owner{ContainerID: strings.Repeat("a", 64), StartedAt: time.Now()},
		TicketHash: strings.Repeat("b", 64),
		Targets: []journal.Target{{
			Name: "db", ContainerID: strings.Repeat("c", 64), ContainerName: "db",
			Before: "running", Step: step, Ready: "running",
			ReadyTimeout: time.Minute, StopTimeout: time.Minute, ExitCodes: []int{0},
		}},
	}
}

func TestRecoverWhileGrantPending(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		store, err := journal.Lock(dir)
		if err != nil {
			t.Fatal(err)
		}

		run := recoveryRun(journal.Preparing, journal.Stopped)
		run.Targets[0].ExitCode = new(int)

		if err := store.Save(run); err != nil {
			t.Fatal(err)
		}

		manager := coordinator.Coordinator{}

		err = whenUnlocked(t.Context(), dir, func(seen *journal.Run) error {
			proof := coordinator.Override{Observed: seen}

			err := manager.FinishWith(t.Context(), dir, run.RunID, proof)
			if errors.Is(err, journal.ErrBusy) {
				// The backup starts before the next retry takes the lock.
				run.Phase = journal.BackingUp
				if err := errors.Join(store.Save(run), store.Close()); err != nil {
					t.Fatal(err)
				}
			}

			return err
		})
		if !errors.Is(err, coordinator.ErrChanged) {
			t.Fatalf("queued confirmation after grant: %v", err)
		}
	})
}

func TestSettledOverrideNeverQueues(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		store, err := journal.Lock(dir)
		if err != nil {
			t.Fatal(err)
		}

		run := recoveryRun(journal.Resuming, journal.Starting)
		run.Attempts = 5

		if err := store.Save(run); err != nil {
			t.Fatal(err)
		}

		// A real writer can finish well inside the retry window for a
		// status probe without changing the last attempt.
		closed := make(chan error, 1)

		time.AfterFunc(17*time.Millisecond, func() { closed <- store.Close() })

		proof := coordinator.Override{SettledAt: "resuming:5", Release: []string{"db"}}
		start := time.Now()

		err = recoverRun(t.Context(), coordinator.Coordinator{}, dir, run.RunID, proof)
		if !errors.Is(err, journal.ErrBusy) || time.Since(start) != 0 {
			t.Errorf("settled confirmation waited %v, got %v", time.Since(start), err)
		}

		if err := <-closed; err != nil {
			t.Fatal(err)
		}

		if got, err := journal.Read(dir); err != nil || got.ActionRef() != proof.SettledAt {
			t.Fatalf("confirmation changed the pending request: %+v, %v", got, err)
		}
	})
}

func TestRecoverRequiresExplicitConfirmation(t *testing.T) {
	t.Parallel()

	for _, args := range [][]string{
		{},
		{"--run-id", "one"},
		{"--confirm-backup-ended"},
		{"--run-id", "one", "--confirm-actions-settled", "resuming:5"},
		{"--run-id", "one", "--confirm-backup-ended", "--confirm-actions-settled="},
	} {
		cmd := NewRoot()
		cmd.SetArgs(append([]string{"recover", "-c", "missing.yaml"}, args...))
		cmd.SetErr(io.Discard)

		if err := cmd.ExecuteContext(t.Context()); !errors.Is(err, errConfirmation) {
			t.Errorf("recover %v returned %v", args, err)
		}
	}
}

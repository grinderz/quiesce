package cli

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
)

func TestRecoverWhileGrantPending(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		store, err := journal.Lock(dir)
		if err != nil {
			t.Fatal(err)
		}

		run := &journal.Run{
			Version: journal.Version, RunID: "one", Plan: "daily", Phase: journal.Preparing, StartedAt: time.Now(),
			Targets: []journal.Target{{
				Name: "db", ContainerID: "id-db", Before: "running", Step: journal.Stopped, ExitCode: new(int),
				StopTimeout: time.Minute, ReadyTimeout: time.Minute, Ready: "running", ExitCodes: []int{0},
			}},
		}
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

		run := &journal.Run{
			Version: journal.Version, RunID: "one", Plan: "daily", Phase: journal.Resuming, StartedAt: time.Now(),
			Attempts: 5, Targets: []journal.Target{{
				Name: "db", ContainerID: "id-db", Before: "running", Step: journal.Starting,
				StopTimeout: time.Minute, ReadyTimeout: time.Minute, Ready: "running", ExitCodes: []int{0},
			}},
		}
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

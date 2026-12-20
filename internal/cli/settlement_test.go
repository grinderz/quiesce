package cli_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/grinderz/quiesce/internal/cli"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
)

func TestActionReference(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	run := &journal.Run{
		Version: journal.Version, RunID: "one", Plan: "daily", Phase: journal.Resuming, StartedAt: time.Now(),
		Attempts: 5, Targets: []journal.Target{{
			Name: "db", ContainerID: "original", Before: "running", Step: journal.Starting,
			StopTimeout: time.Minute, ReadyTimeout: time.Minute, Ready: "running", ExitCodes: []int{0},
		}},
	}

	save := func() {
		t.Helper()

		store, err := journal.Lock(dir)
		if err != nil {
			t.Fatal(err)
		}

		if err := store.Save(run); err != nil {
			t.Fatal(err)
		}

		// The writer could still send the recorded start at this point.
		status := statusOutput(t, "", "", "--state-dir", dir, "--json")
		if strings.Contains(status, "action_ref") || !strings.Contains(status, "resuming") {
			t.Errorf("status during dispatch: %s", status)
		}

		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}

	save()

	if got := statusOutput(t, "", "", "--state-dir", dir); !strings.Contains(got, "resuming:5") {
		t.Fatalf("missing action reference: %s", got)
	}

	// A watcher settles the first request and loses the next reply.
	// Run ID, target, phase and step still look identical to the operator.
	run.Attempts++

	save()

	if got := statusOutput(t, "", "", "--state-dir", dir, "--json"); !strings.Contains(got, `"action_ref":"resuming:6"`) {
		t.Fatalf("missing new action reference: %s", got)
	}

	for _, stale := range []string{"resuming:5", "preparing:6", "true"} {
		if err := recoverWithReference(t, dir, stale); !errors.Is(err, coordinator.ErrChanged) {
			t.Fatalf("stale confirmation %q: %v", stale, err)
		}

		if got, err := journal.Read(dir); err != nil || got.Targets[0].Step != journal.Starting || got.Attempts != 6 {
			t.Fatalf("stale release modified the journal: %+v, %v", got, err)
		}
	}

	if err := recoverWithReference(t, dir, "resuming:6"); err != nil {
		t.Fatal(err)
	}

	if _, err := journal.Read(dir); !errors.Is(err, journal.ErrIdle) {
		t.Fatalf("release did not complete: %v", err)
	}
}

func recoverWithReference(t *testing.T, dir, ref string) error {
	t.Helper()

	cfg := fmt.Sprintf(`version: 1
state_dir: %q
docker: {socket: %q}
targets: {db: {docker: {container: db}}}
plans: {daily: {targets: [db]}}
`, dir, dockerSocket(t, nil))
	cmd := cli.NewRoot()
	cmd.SetIn(strings.NewReader(cfg))
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{
		"recover", "-c", "-", "--run-id", "one", "--confirm-backup-ended",
		"--confirm-actions-settled", ref, "--release", "db",
	})

	if err := cmd.ExecuteContext(t.Context()); err != nil {
		return fmt.Errorf("recover: %w", err)
	}

	return nil
}

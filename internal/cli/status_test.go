package cli_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/grinderz/quiesce/internal/cli"
	"github.com/grinderz/quiesce/internal/journal"
)

func statusOutput(t *testing.T, input, wantErr string, args ...string) string {
	t.Helper()

	var stdout, stderr bytes.Buffer

	cmd := cli.NewRoot()
	cmd.SetArgs(append([]string{"status"}, args...))
	cmd.SetIn(strings.NewReader(input))
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)

	err := cmd.Execute()
	if wantErr != "" {
		if err == nil || stdout.Len() != 0 || !strings.Contains(stderr.String(), wantErr) {
			t.Fatalf("error %v, stdout %q, stderr %q, want %q", err, stdout.String(), stderr.String(), wantErr)
		}
	} else if err != nil || stderr.Len() != 0 {
		t.Fatalf("unexpected error %v, stderr %q", err, stderr.String())
	}

	return strings.TrimSpace(stdout.String())
}

func TestStatusIdle(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "unset")

	if got := statusOutput(t, "", "", "--state-dir", dir, "--json"); got != `{"phase":"idle"}` {
		t.Errorf("idle JSON = %q", got)
	}

	if got := statusOutput(t, "", "", "--state-dir", dir); !strings.Contains(got, "idle") {
		t.Errorf("idle text = %q", got)
	}

	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no journal directory, got %v", err)
	}
}

func TestStatusDuringRun(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := journal.Lock(dir)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})

	run := &journal.Run{
		Version: journal.Version, RunID: "test", Plan: "demo", Phase: journal.Resuming, Error: "not ready",
		StartedAt: time.Now().UTC().Add(time.Hour), // Exercise backwards clock adjustments.
		Targets: []journal.Target{{
			Name: "app", ContainerID: "private-id", Before: "running", Step: journal.Stopped,
			Ready: "running", ReadyTimeout: time.Minute, StopTimeout: time.Minute, ExitCodes: []int{0},
		}},
	}
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	// Reading the frozen plan only requires the location of the journal.
	cfg := fmt.Sprintf(`version: 1
state_dir: %q
targets: {other: {docker: {container: unrelated}}}
plans: {changed: {targets: [other]}}
`, dir)

	const want = `{"run_id":"test","plan":"demo","phase":"resuming","elapsed":"0s","pending":["app"],"error":"not ready"}`
	if got := statusOutput(t, cfg, "", "-c", "-", "--json"); got != want {
		t.Errorf("active JSON = %q, want %q", got, want)
	}

	got := statusOutput(t, "", "", "--state-dir", dir)
	if strings.Contains(got, "private-id") || strings.Join(strings.Fields(got), " ") !=
		"Phase resuming Run ID test Plan demo Elapsed 0s Pending app Error not ready" {
		t.Errorf("active text = %q", got)
	}

	run.Targets[0].Before = "exited"
	run.Targets[0].Step = journal.Skipped

	run.Error = ""
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	if got := statusOutput(t, "", "", "--state-dir", dir, "--json"); !strings.Contains(got, `"pending":[]`) {
		t.Errorf("no pending targets, got %q", got)
	}

	run.Warning = "app changed during the backup"
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	if got := statusOutput(t, "", "", "--state-dir", dir, "--json"); !strings.Contains(got, `"warning":"app changed`) {
		t.Errorf("missing JSON warning, got %q", got)
	}

	const warning = "Warning  app changed during the backup"
	if got := statusOutput(t, "", "", "--state-dir", dir); !strings.Contains(got, warning) {
		t.Errorf("missing text warning, got %q", got)
	}
}

func TestStatusErrors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "active.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}

	statusOutput(t, "", "read status", "--state-dir", dir, "--json")
	statusOutput(t, "", "absolute path", "--state-dir", "relative")
	statusOutput(t, "", "--config", "--state-dir", dir, "--config", "-")
	statusOutput(t, "version: 2", "version", "-c", "-")
	statusOutput(t, "", "extra", "extra")
}

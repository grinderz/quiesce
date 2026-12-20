package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/grinderz/quiesce/internal/cli"
	"github.com/grinderz/quiesce/internal/control"
	"github.com/grinderz/quiesce/internal/journal"
)

func TestBeginRetryAfterDialFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "backup.ticket")
	socket := filepath.Join(dir, "control.sock")
	args := []string{"begin", "daily", "--ticket", path}

	if _, _, err := queryCLI(t, socket, args...); !errors.Is(err, control.ErrNotSent) {
		t.Fatalf("begin without socket returned %v", err)
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unsent begin left a ticket, stat error %v", err)
	}

	stub := dockerSocket(t, map[string]any{"POST /v1/begin/daily": map[string]string{"run_id": "run1"}})
	if err := os.Rename(stub, socket); err != nil {
		t.Fatal(err)
	}

	if out, _, err := queryCLI(t, socket, args...); err != nil || out != "run1\n" {
		t.Fatalf("retry failed: %v", err)
	}

	// A failed end must retain the successful begin's ticket for another retry.
	if err := os.Remove(socket); err != nil {
		t.Fatal(err)
	}

	out, stderr, err := queryCLI(t, socket, "end", "daily", "--ticket", path)
	if !errors.Is(err, control.ErrNotSent) {
		t.Fatalf("end without socket returned %v", err)
	}

	data, err := os.ReadFile(path)
	secret := strings.TrimSpace(string(data))

	if err != nil || !control.ValidTicket(secret) || strings.Contains(out+stderr, secret) {
		t.Fatalf("failed end lost or disclosed the ticket, read error %v", err)
	}
}

func TestHookRejectsInvalidPlanBeforeTicket(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "backup.ticket")
	socket := dockerSocket(t, nil)

	for _, action := range []string{"begin", "end"} {
		for _, name := range []string{"", "app data", "app/data", ".app", strings.Repeat("a", 16<<10)} {
			_, _, err := queryCLI(t, socket, action, name, "--ticket", path)
			if err == nil || !strings.Contains(err.Error(), "invalid plan name") {
				t.Errorf("%s %.40q returned %v", action, name, err)
			}
		}
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("invalid plan left a ticket, stat error %v", err)
	}
}

func TestReadOnlyHookTickets(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "backup.ticket")
	socket := serveCLI(t, t.TempDir(), dockerSocket(t, nil))

	for range 2 {
		if _, _, err := queryCLI(t, socket, "begin", "appdata", "--ticket", path); !errors.Is(err, control.ErrRejected) {
			t.Fatalf("read-only begin returned %v", err)
		}
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read-only begin left a ticket, stat error %v", err)
	}

	// A read-only daemon cannot acknowledge a backup started in managed mode.
	data := control.NewTicket() + "\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, err := queryCLI(t, socket, "end", "appdata", "--ticket", path); err == nil {
		t.Fatal("read-only daemon acknowledged end")
	}

	if got, err := os.ReadFile(path); err != nil || string(got) != data {
		t.Errorf("failed end lost the existing ticket, read error %v", err)
	}
}

func TestBeginReconciliation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, begin, end string
	}{
		{"lost reply", "lost", "ok"},
		{"invalid reply", "invalid", "ok"},
		{"end warning", "lost", "warning"},
		{"unconfirmed end", "lost", "lost"},
		{"lost rejection", "lost", "mismatch"},
		{"unfinished rollback", "incomplete", "incomplete"},
		{"rollback resumed", "incomplete", "ok"},
		{"replaced ticket", "replaced", "ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkReconciliation(t, tc.begin, tc.end)
		})
	}
}

func writeHookReply(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()

	if _, err := io.WriteString(w, body); err != nil {
		t.Error(err)
	}
}

func checkReconciliation(t *testing.T, begin, end string) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "backup.ticket")

	var issued atomic.Value

	socket := hookSocket(t, path, begin, end, &issued)
	out, stderr, err := queryCLI(t, socket, "begin", "daily", "--ticket", path)
	secret, _ := issued.Load().(string)

	if err == nil || control.IsEndWarning(err) {
		t.Fatal("begin must fail even after recovery")
	}

	if !control.ValidTicket(secret) || strings.Contains(out+stderr+err.Error(), secret) {
		t.Fatal("missing or disclosed ticket")
	}

	if begin == "replaced" && (out != "run1\n" || !strings.Contains(stderr, "ticket path changed")) {
		t.Error("missing run ID or replacement diagnosis")
	}

	if end == "warning" && !strings.Contains(stderr, "db changed") {
		t.Error("end warning was lost")
	}

	if end == "incomplete" && (!strings.Contains(stderr, "preparation incomplete") ||
		!strings.Contains(stderr, "recovery incomplete")) {
		t.Error("missing begin or end diagnosis")
	}

	checkBeginTicket(t, path, secret, begin, end)
}

func checkBeginTicket(t *testing.T, path, secret, begin, end string) {
	t.Helper()

	data, readErr := os.ReadFile(path)

	switch {
	case begin == "replaced":
		if readErr != nil || string(data) != "another run" {
			t.Error("replacement changed")
		}
	case end == "ok" || end == "warning":
		if !errors.Is(readErr, os.ErrNotExist) {
			t.Error("ticket remained after acknowledged recovery")
		}
	default:
		if readErr != nil || string(data) != secret+"\n" {
			t.Error("lost unacknowledged ticket")
		}
	}
}

func hookSocket(t *testing.T, path, begin, end string, issued *atomic.Value) string {
	t.Helper()

	const header = "Quiesce-Ticket"

	return dockerSocket(t, map[string]any{
		"POST /v1/begin/daily": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			issued.Store(r.Header.Get(header))

			switch begin {
			case "lost":
				panic(http.ErrAbortHandler)
			case "invalid":
				writeHookReply(t, w, `{}`)
			case "incomplete":
				w.WriteHeader(http.StatusServiceUnavailable)
				writeHookReply(t, w, `{"error":"preparation incomplete"}`)
			case "replaced":
				if err := os.Rename(path, path+".old"); err != nil {
					t.Error(err)
				}

				if err := os.WriteFile(path, []byte("another run"), 0o600); err != nil {
					t.Error(err)
				}

				writeHookReply(t, w, `{"run_id":"run1"}`)
			}
		}),
		"POST /v1/end/daily": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			secret, _ := issued.Load().(string)
			if !control.ValidTicket(secret) || r.Header.Get(header) != secret {
				t.Error("end used a different ticket")
			}

			switch end {
			case "ok":
				writeHookReply(t, w, `{"ended":true}`)
			case "warning":
				writeHookReply(t, w, `{"ended":true,"warning":"db changed"}`)
			case "lost":
				panic(http.ErrAbortHandler)
			case "mismatch":
				w.WriteHeader(http.StatusConflict)
				writeHookReply(t, w, `{"error":"ticket does not match"}`)
			case "incomplete":
				w.WriteHeader(http.StatusServiceUnavailable)
				writeHookReply(t, w, `{"error":"recovery incomplete"}`)
			}
		}),
	})
}

type brokenOutput struct {
	t    *testing.T
	path string
}

func (out brokenOutput) Write([]byte) (int, error) {
	out.checkLock()

	return 0, io.ErrClosedPipe
}

func (out brokenOutput) checkLock() {
	out.t.Helper()

	file, err := os.Open(out.path)
	if err != nil {
		out.t.Error(err)
		return
	}

	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); !errors.Is(err, unix.EWOULDBLOCK) {
		out.t.Errorf("ticket lock during failed begin: %v", err)
	}

	if err := file.Close(); err != nil {
		out.t.Error(err)
	}
}

func TestBeginOutputFailure(t *testing.T) {
	t.Parallel()

	out := brokenOutput{t, filepath.Join(t.TempDir(), "backup.ticket")}
	socket := dockerSocket(t, map[string]any{
		"POST /v1/begin/daily": map[string]string{"run_id": "run1"},
		"POST /v1/end/daily": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			out.checkLock()
			writeHookReply(t, w, `{"ended":true}`)
		}),
	})
	cmd := cli.NewRoot()
	cmd.SetArgs([]string{"begin", "daily", "--ticket", out.path, "--socket", socket})
	cmd.SetOut(out)
	cmd.SetErr(io.Discard)

	if err := cmd.ExecuteContext(t.Context()); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("missing write failure: %v", err)
	}

	if _, err := os.Stat(out.path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ticket after recovery: %v", err)
	}
}

func TestBeginKeepsTicketAfterInvalidReply(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "backup.ticket")
	// The first POST was sent. Only the compensating end fails to dial.
	dir := t.TempDir()
	link := filepath.Join(dir, "control.sock")

	socket := dockerSocket(t, map[string]any{
		"POST /v1/begin/daily": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if err := os.Remove(link); err != nil {
				t.Error(err)
			}

			writeHookReply(t, w, `{}`)
		}),
	})
	if err := os.Symlink(socket, link); err != nil {
		t.Fatal(err)
	}

	out, stderr, err := queryCLI(t, link, "begin", "daily", "--ticket", path)
	if !errors.Is(err, control.ErrNotSent) || !strings.Contains(stderr, "invalid") {
		t.Fatalf("missing begin or end diagnosis: %v", err)
	}

	data, readErr := os.ReadFile(path)

	secret := strings.TrimSpace(string(data))
	if readErr != nil || !control.ValidTicket(secret) || strings.Contains(out+stderr, secret) {
		t.Fatal("uncertain begin lost or disclosed the ticket")
	}
}

func TestServePlan(t *testing.T) {
	t.Parallel()
	socket := serveCLI(t, t.TempDir(), dockerSocket(t, dockerReplies()))

	stdout, stderr, err := queryCLI(t, socket, "plan", "appdata")
	if err != nil || stderr != "" {
		t.Fatalf("plan failed: %v, stderr %q", err, stderr)
	}

	const want = "Target Container State Health Stop wave Start wave Ready " +
		"app news running - 1 2 running db postgres running healthy 2 1 healthy " +
		"dump backup exited - - - skipped Hook owner backrest (running)"
	if got := strings.Join(strings.Fields(stdout), " "); got != want {
		t.Errorf("plan = %q, want %q", got, want)
	}
}

func TestServeStatus(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "state")

	socket := serveCLI(t, dir, dockerSocket(t, nil))
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("idle status created journal directory: %v", err)
	}

	// The daemon must reject an unknown plan without opening Docker.
	stdout, stderr, err := queryCLI(t, socket, "plan", "missing")
	if err == nil || stdout != "" || !strings.Contains(stderr, "unknown plan") {
		t.Fatalf("unknown plan returned stdout %q, stderr %q, error %v", stdout, stderr, err)
	}

	store, err := journal.Lock(dir)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})

	if err := store.Save(&journal.Run{
		Version: journal.Version, RunID: "run1", Plan: "appdata", Phase: journal.Resuming, StartedAt: time.Now().UTC(),
		Targets: []journal.Target{{
			Name: "db", ContainerID: "private-id", Before: "running", Step: journal.Starting, Ready: "healthy",
			ReadyTimeout: time.Minute, StopTimeout: time.Minute, ExitCodes: []int{0},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	report := statusOutput(t, "", "", "--socket", socket, "--json")
	if !strings.Contains(report, `"run_id":"run1"`) || !strings.Contains(report, `"pending":["db"]`) ||
		strings.Contains(report, "private-id") {
		t.Errorf("unexpected active status %q", report)
	}

	if err := store.Clear(); err != nil {
		t.Fatal(err)
	}

	if got := statusOutput(t, "", "", "--socket", socket); !strings.Contains(got, "idle") {
		t.Errorf("stale status: %q", got)
	}

	if err := os.WriteFile(filepath.Join(dir, "active.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, err = queryCLI(t, socket, "status", "--json")
	if err == nil || stdout != "" || !strings.Contains(stderr, "journal") || strings.Contains(stderr, dir) {
		t.Errorf("invalid journal returned stdout %q, stderr %q, error %v", stdout, stderr, err)
	}
}

func TestServeSocketFlags(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	socket := filepath.Join(dir, "missing.sock")
	for _, tc := range []struct {
		path, want string
		args       []string
	}{
		{socket, "cannot be combined", []string{"status", "--config", "missing.yaml"}},
		{socket, "cannot be combined", []string{"status", "--state-dir", dir}},
		{socket, "cannot be combined", []string{"plan", "appdata", "-c", "missing.yaml"}},
		{"", "absolute path", []string{"status"}},
		{"relative.sock", "absolute path", []string{"plan", "appdata"}},
		{socket, "missing.sock", []string{"status"}},
		{socket, "missing.sock", []string{"plan", "appdata"}},
	} {
		stdout, stderr, err := queryCLI(t, tc.path, tc.args...)
		if err == nil || stdout != "" || !strings.Contains(stderr, tc.want) || strings.Contains(stderr, ".yaml") {
			t.Errorf("%v --socket %q returned stdout %q, stderr %q, error %v", tc.args, tc.path, stdout, stderr, err)
		}
	}
}

func queryCLI(t *testing.T, socket string, args ...string) (string, string, error) {
	t.Helper()

	var stdout, stderr bytes.Buffer

	cmd := cli.NewRoot()
	cmd.SetArgs(append(args, "--socket", socket))
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	err := cmd.ExecuteContext(t.Context())

	return stdout.String(), stderr.String(), err
}

func serveCLI(t *testing.T, dir, engine string) string {
	t.Helper()

	const config = `version: 1
control_socket: %q
state_dir: %q
docker: {socket: %q}
targets:
  db: {docker: {compose: {project: reader, service: db}}, ready: healthy}
  app: {docker: {container: news}, requires: [db]}
  dump: {docker: {container: backup}, requires: [db]}
plans:
  appdata: {targets: [app, db, dump], hook_owner: {docker: {container: backrest}}}
`

	parent := t.TempDir()
	if err := os.Chmod(parent, 0o700); err != nil {
		t.Fatal(err)
	}

	socket := filepath.Join(parent, "control.sock")
	cmd := cli.NewRoot()
	cmd.SetArgs([]string{"serve", "--config", "-"})
	cmd.SetIn(strings.NewReader(fmt.Sprintf(config, socket, dir, engine)))
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	var result error

	go func() {
		defer close(done)

		result = cmd.ExecuteContext(ctx)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case <-done:
			if result != nil {
				t.Errorf("serve returned %v", result)
			}
		case <-time.After(5 * time.Second):
			t.Error("serve did not stop after cancellation")
		}

		if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("socket remained after shutdown: %v", err)
		}
	})

	// Wait until the daemon replies to a complete request.
	deadline := time.After(5 * time.Second)

	for {
		stdout, stderr, err := queryCLI(t, socket, "status", "--json")
		if err == nil {
			if strings.TrimSpace(stdout) != `{"phase":"idle"}` || stderr != "" {
				t.Fatalf("initial status: stdout %q, stderr %q", stdout, stderr)
			}

			return socket
		}

		select {
		case <-done:
			t.Fatalf("serve exited before first request: %v", result)
		case <-deadline:
			t.Fatalf("status never became available: %v, stderr %q", err, stderr)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

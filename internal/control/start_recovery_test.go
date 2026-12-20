package control

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/moby/moby/api/types/container"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/docker"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

type startScenario struct {
	name        string
	conflicts   int32
	failInspect bool
	loseReply   bool
}

func TestStaleStartError(t *testing.T) {
	t.Parallel()

	for _, tc := range []startScenario{
		{name: "lost reply", conflicts: 1, loseReply: true},
		{name: "lost reply and failed inspection", conflicts: 1, failInspect: true, loseReply: true},
		{name: "repeated conflict", conflicts: 2},
		{name: "repeated conflict and failed inspection", conflicts: 2, failInspect: true},
		{name: "lost reply after repeated conflict", conflicts: 2, failInspect: true, loseReply: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkStaleStartError(t, tc)
		})
	}
}

func (probe *startProbe) firstConflict(t *testing.T) (*manager, Client, string, string) {
	t.Helper()

	cfg, err := config.Decode(strings.NewReader(`version: 1
targets:
  db: {docker: {container: db}}
  web: {docker: {container: web}, requires: [db]}
plans:
  daily: {targets: [db, web], hook_owner: {docker: {container: backup}}}
`))
	if err != nil {
		t.Fatal(err)
	}

	cfg.StateDir = t.TempDir()
	cfg.DockerSocket = probe.socket(t, cfg.StateDir)
	worker := &manager{cfg: cfg}
	client := testClient(t, handler{cfg: cfg, manage: worker}.ServeHTTP)
	ticket := NewTicket()

	id, err := client.Begin(t.Context(), "daily", ticket)
	if err != nil {
		t.Fatal(err)
	}

	// The first attempt records a new port conflict. The worker may retry.
	if err := client.End(t.Context(), "daily", ticket); err == nil || probe.dbStarts.Load() != 1 {
		t.Fatalf("first start: %v, attempts %d", err, probe.dbStarts.Load())
	}

	return worker, client, id, ticket
}

func checkStaleStartError(t *testing.T, tc startScenario) {
	t.Helper()

	probe := &startProbe{scenario: tc}
	worker, client, id, ticket := probe.firstConflict(t)
	cfg := worker.cfg

	err := worker.recover(t.Context())
	if err == nil || probe.dbStarts.Load() != 2 || probe.webStarts.Load() != 0 {
		t.Fatalf("second start: %v, starts db=%d web=%d", err, probe.dbStarts.Load(), probe.webStarts.Load())
	}

	// A fresh worker may retry a confirmed conflict even if the first
	// inspection after the second request failed. The port is now free.
	if tc.conflicts == 2 {
		restarted := &manager{cfg: cfg}
		err = restarted.recover(t.Context())
	}

	want := tc.conflicts + 1
	if probe.dbStarts.Load() != want || probe.dropInspect.Load() || (err != nil) != tc.loseReply {
		t.Fatalf("retry: %v, attempts %d, want %d", err, probe.dbStarts.Load(), want)
	}

	if tc.loseReply {
		probe.checkPending(t, cfg, id, want)

		// Once the queued request takes effect the dependent may start.
		probe.delivered.Store(true)

		if err := (&manager{cfg: cfg}).recover(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	err = client.End(t.Context(), "daily", ticket)
	if err != nil || probe.dbStarts.Load() != want || probe.webStarts.Load() != 1 {
		t.Fatalf("recovery: %v, starts db=%d web=%d", err, probe.dbStarts.Load(), probe.webStarts.Load())
	}
}

// Interrupt the worker after the real adapter recognizes Docker's 500,
// before the coordinator can record the reply for this attempt.
type crashOnStartFailure struct{ *docker.Runtime }

func (rt crashOnStartFailure) Start(ctx context.Context, id string) error {
	err := rt.Runtime.Start(ctx, id)
	if errors.Is(err, plan.ErrStartFailureReported) {
		panic(err)
	}

	return err
}

func TestStartCrashBeforeSavingFailure(t *testing.T) {
	t.Parallel()

	probe := &startProbe{scenario: startScenario{conflicts: 2}}
	worker, client, id, ticket := probe.firstConflict(t)
	cfg := worker.cfg
	interrupted := coordinator.Coordinator{Runtime: crashOnStartFailure{startRuntime(t, cfg)}}

	func() {
		defer func() {
			got := recover()
			if err, ok := got.(error); !ok || !errors.Is(err, plan.ErrStartFailureReported) {
				t.Fatalf("expected interruption after HTTP 500, got %v", got)
			}
		}()

		_ = interrupted.Recover(t.Context(), cfg.StateDir)
	}()

	// The first conflict is still visible. No new start may be dispatched
	// by a fresh worker or by an operator trying to release the database.
	probe.checkPending(t, cfg, id, 2)

	status, err := client.Status(t.Context())
	if err != nil || status.RunID != id || status.ActionRef != "resuming:4" {
		t.Fatalf("status after two stops and two starts: %+v, %v", status, err)
	}

	operator := coordinator.Coordinator{Runtime: startRuntime(t, cfg)}
	settle := coordinator.Override{SettledAt: status.ActionRef}

	err = operator.FinishWith(t.Context(), cfg.StateDir, id, settle)
	if err != nil || probe.dbStarts.Load() != 3 || probe.webStarts.Load() != 1 {
		t.Fatalf("settlement: %v, starts db=%d web=%d", err, probe.dbStarts.Load(), probe.webStarts.Load())
	}

	err = client.End(t.Context(), "daily", ticket)
	if err != nil || probe.dbStarts.Load() != 3 || probe.webStarts.Load() != 1 {
		t.Fatalf("receipt: %v, starts db=%d web=%d", err, probe.dbStarts.Load(), probe.webStarts.Load())
	}
}

func (probe *startProbe) checkPending(t *testing.T, cfg *config.Config, id string, want int32) {
	t.Helper()

	// A previous 500 cannot settle a later request whose reply was lost.
	restarted := &manager{cfg: cfg}
	if err := restarted.recover(t.Context()); err == nil || probe.dbStarts.Load() != want {
		t.Fatal("stale error settled a later request")
	}

	checkReleaseBlocked(t, cfg, id)

	run, err := journal.Read(cfg.StateDir)
	if err != nil || run.Phase != journal.Resuming || run.Targets[0].Step != journal.Starting ||
		run.Targets[0].StartFailureReported || probe.dbStarts.Load() != want || probe.webStarts.Load() != 0 {
		t.Fatalf("lost intent: %+v, %v, starts db=%d web=%d", run, err, probe.dbStarts.Load(), probe.webStarts.Load())
	}
}

func startRuntime(t *testing.T, cfg *config.Config) *docker.Runtime {
	t.Helper()

	runtime, err := docker.NewRuntime(cfg.DockerSocket)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	})

	return runtime
}

func checkReleaseBlocked(t *testing.T, cfg *config.Config, id string) {
	t.Helper()

	operator := coordinator.Coordinator{Runtime: startRuntime(t, cfg)}
	release := coordinator.Override{Release: []string{"db"}}

	if err := operator.FinishWith(t.Context(), cfg.StateDir, id, release); err == nil {
		t.Fatal("released a database with a pending start")
	}
}

type startProbe struct {
	scenario               startScenario
	dbStarts, webStarts    atomic.Int32
	dropInspect, delivered atomic.Bool
}

func (probe *startProbe) startDatabase(w http.ResponseWriter) {
	attempt := probe.dbStarts.Add(1)
	if attempt == 2 {
		probe.dropInspect.Store(probe.scenario.failInspect)
	}

	if attempt <= probe.scenario.conflicts {
		http.Error(w, "port is already allocated", http.StatusInternalServerError)
		return
	}

	if probe.scenario.loseReply {
		// Disconnect while the request is queued and the old error is visible.
		panic(http.ErrAbortHandler)
	}

	probe.delivered.Store(true)
	w.WriteHeader(http.StatusNoContent)
}

// A crash during inspection must leave the reply to this attempt on disk.
func (probe *startProbe) checkStartReply(t *testing.T, dir string) {
	t.Helper()

	reported := probe.dbStarts.Load() <= probe.scenario.conflicts

	run, err := journal.Read(dir)
	if err != nil || run.Targets[0].Step != journal.Starting || run.Targets[0].StartFailureReported != reported {
		t.Errorf("unexpected journal before inspection: %+v, %v", run, err)
	}
}

func (probe *startProbe) socket(t *testing.T, dir string) string {
	t.Helper()

	database, web, owner := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)

	const prefix = "/v1.47/containers/"

	var dbStopped, webStopped atomic.Bool

	return testClient(t, func(w http.ResponseWriter, r *http.Request) {
		inspect := func(id, name string, stopped bool) {
			state := &container.State{Status: container.StateRunning, Running: true, StartedAt: "2026-01-01T10:00:00Z"}
			if stopped {
				state.Status, state.Running = container.StateExited, false
				if id == database && probe.dbStarts.Load() != 0 {
					state.Error, state.ExitCode = "port is already allocated", 128
				}
			} else if probe.delivered.Load() && id != owner {
				state.StartedAt = "2026-01-01T10:01:00Z"
			}

			reply(w, http.StatusOK, container.InspectResponse{
				ID: id, Name: "/" + name, Config: &container.Config{}, State: state,
			})
		}

		switch r.Method + " " + r.URL.Path {
		case "HEAD /_ping":
			w.Header().Set("Api-Version", "1.47")
		case "GET " + prefix + "json":
			reply(w, http.StatusOK, []container.Summary{
				{ID: database, Names: []string{"/db"}},
				{ID: web, Names: []string{"/web"}},
				{ID: owner, Names: []string{"/backup"}},
			})
		case "GET " + prefix + owner + "/json":
			inspect(owner, "backup", false)
		case "GET " + prefix + web + "/json":
			inspect(web, "web", webStopped.Load())
		case "GET " + prefix + database + "/json":
			if probe.dropInspect.Swap(false) {
				probe.checkStartReply(t, dir)
				http.Error(w, "unavailable", http.StatusServiceUnavailable)

				return
			}

			inspect(database, "db", dbStopped.Load() && !probe.delivered.Load())
		case "POST " + prefix + web + "/stop":
			webStopped.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "POST " + prefix + database + "/stop":
			dbStopped.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "POST " + prefix + web + "/start":
			if !probe.delivered.Load() {
				t.Error("web started before the database")
			}

			probe.webStarts.Add(1)
			webStopped.Store(false)
			w.WriteHeader(http.StatusNoContent)
		case "POST " + prefix + database + "/start":
			probe.startDatabase(w)
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
		}
	}).Socket
}

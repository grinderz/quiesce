package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

const (
	testID         = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	getContainer   = "GET /v1.47/containers/" + testID + "/json"
	listContainers = "GET /v1.47/containers/json?all=1"
	postContainer  = "POST /v1.47/containers/" + testID
)

type exchange struct {
	request string
	reply   any
}

// Serve an ordered sequence on a private Unix socket. Unexpected mutations,
// extra retries and attempts to resolve a journaled ID by name all fail.
func runtimeWith(t *testing.T, calls ...exchange) *Runtime {
	t.Helper()

	path := filepath.Join(t.TempDir(), "engine.sock")

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	if err != nil {
		t.Fatal(err)
	}

	var lock sync.Mutex

	server := &http.Server{
		ReadHeaderTimeout: time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			lock.Lock()
			defer lock.Unlock()

			key := r.Method + " " + r.RequestURI
			if len(calls) == 0 || key != calls[0].request {
				t.Errorf("unexpected request %q", key)
				http.NotFound(w, r)

				return
			}

			body := calls[0].reply
			calls = calls[1:]

			switch value := body.(type) {
			case nil:
				w.Header().Set("Api-Version", "1.47")
			case int:
				w.WriteHeader(value)
			case http.HandlerFunc:
				value(w, r)
			default:
				w.Header().Set("Content-Type", "application/json")

				if err := json.NewEncoder(w).Encode(body); err != nil {
					t.Error(err)
				}
			}
		}),
	}

	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()

	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}

		lock.Lock()
		defer lock.Unlock()

		if len(calls) > 0 {
			t.Errorf("missing request %q", calls[0].request)
		}
	})

	runtime, err := NewRuntime(path)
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

func TestRuntime(t *testing.T) {
	t.Parallel()

	running := container.InspectResponse{
		ID: testID, Name: "/db", Config: &container.Config{},
		State: &container.State{Status: container.StateRunning, Running: true},
	}
	stopped := container.InspectResponse{
		ID: testID, Name: "/renamed", Config: &container.Config{},
		State: &container.State{Status: container.StateExited, ExitCode: 143},
	}
	engine := runtimeWith(t,
		exchange{"HEAD /_ping", nil},
		exchange{listContainers, []container.Summary{{ID: testID, Names: []string{"/db"}}}},
		exchange{getContainer, running},
		exchange{postContainer + "/stop?t=120", http.StatusNoContent},
		exchange{getContainer, stopped},
		exchange{postContainer + "/start", http.StatusNoContent},
		exchange{getContainer, running},
	)

	name := "db"

	initial, err := engine.Resolve(t.Context(), config.Selector{Container: &name})
	if err != nil || initial.ID != testID || initial.Status != "running" {
		t.Fatalf("resolve = %#v, %v", initial, err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	if err := engine.Stop(ctx, initial.ID, 2*time.Minute); err != nil {
		t.Fatal(err)
	}

	state, err := engine.Inspect(ctx, initial.ID)
	if err != nil || state.Status != "exited" || state.Name != "renamed" || state.ExitCode != 143 {
		t.Fatalf("inspect = %#v, %v", state, err)
	}

	if err := engine.Start(ctx, initial.ID); err != nil {
		t.Fatal(err)
	}

	if err := engine.AwaitSettled(ctx, initial.ID, journal.Starting, journal.StartObservation{}); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeUncertainOutcome(t *testing.T) {
	t.Parallel()

	var unknown journal.StartObservation

	const (
		before = "2026-01-01T00:00:00Z"
		after  = "2026-01-01T00:00:05Z"
	)

	prior := journal.StartObservation{StartBaseline: before, StartErrorWasEmpty: new(true)}
	running := container.InspectResponse{
		ID: testID, Name: "/db", Config: &container.Config{},
		State: &container.State{Status: container.StateRunning, Running: true},
	}
	stopped := running
	stopped.State = &container.State{Status: container.StateExited}
	replaced := running
	replaced.ID = strings.Repeat("b", 64)
	// Docker resets a failed start and records why before it replies.
	failed := running
	failed.State = &container.State{
		Status: container.StateExited, ExitCode: 128, Error: "port is already allocated", StartedAt: before,
	}
	// The start took effect, then the service exited before inspection.
	crashed := running
	crashed.State = &container.State{Status: container.StateExited, ExitCode: 1, StartedAt: after}
	engine := runtimeWith(t,
		exchange{"HEAD /_ping", nil},
		exchange{postContainer + "/stop?t=1", http.StatusInternalServerError},
		exchange{getContainer, running},
		exchange{getContainer, stopped},
		// A gateway error leaves the start ambiguous. A Docker 500 does not.
		exchange{postContainer + "/start", http.StatusBadGateway},
		exchange{getContainer, stopped},
		exchange{getContainer, failed},
		exchange{getContainer, failed},
		exchange{getContainer, crashed},
		exchange{getContainer, crashed},
		exchange{getContainer, replaced},
		exchange{getContainer, http.StatusNotFound},
		exchange{listContainers, []container.Summary{}},
	)

	stop, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
	defer cancel()

	if err := engine.Stop(stop, testID, time.Minute); err == nil || errors.Is(err, plan.ErrRefused) {
		t.Fatalf("stop with Docker error = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Stopping, unknown); !errors.Is(err, errUnsettled) {
		t.Errorf("running after stop = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Stopping, unknown); err != nil {
		t.Errorf("exited after stop = %v", err)
	}

	start, cancelStart := context.WithTimeout(t.Context(), time.Minute)
	defer cancelStart()

	if err := engine.Start(start, testID); err == nil || errors.Is(err, plan.ErrRefused) {
		t.Fatalf("start with Docker error = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, unknown); !errors.Is(err, errUnsettled) {
		t.Errorf("exited after start = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, prior); !errors.Is(err, plan.ErrRefused) {
		t.Errorf("rolled back start = %v", err)
	}

	legacy := journal.StartObservation{StartBaseline: before}
	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, legacy); !errors.Is(err, errUnsettled) {
		t.Errorf("error with an unknown previous state = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, prior); err != nil {
		t.Errorf("start time advanced = %v", err)
	}

	current := journal.StartObservation{StartBaseline: after}
	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, current); !errors.Is(err, errUnsettled) {
		t.Errorf("start time at baseline = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, unknown); !errors.Is(err, plan.ErrIdentity) {
		t.Errorf("replacement after start = %v", err)
	}

	if err := engine.AwaitSettled(t.Context(), testID, journal.Starting, unknown); !errors.Is(err, plan.ErrGone) {
		t.Errorf("missing container = %v", err)
	}
}

func TestStartOutcomeAfterExit(t *testing.T) {
	t.Parallel()

	const (
		stamp = "2026-03-20T13:14:00Z"
		later = "2026-03-20T13:14:00.000000001Z"
		zero  = "0001-01-01T00:00:00Z"
	)

	for _, tc := range []struct {
		name, baseline, current string
		wasClear, hasError      bool
		want                    error
	}{
		{"later instant", stamp, later, true, false, nil},
		{"later with prior error", stamp, later, false, true, nil},
		{"fresh failure", stamp, stamp, true, true, plan.ErrRefused},
		{"previous failure", stamp, stamp, false, true, errUnsettled},
		{"old journal", "", stamp, false, true, errUnsettled},
		{"unchanged", stamp, stamp, true, false, errUnsettled},
		{"extra precision", stamp, "2026-03-20T13:14:00.000000000Z", true, false, errUnsettled},
		{"same instant in another zone", stamp, "2026-03-20T15:14:00+02:00", true, false, errUnsettled},
		{"backwards", later, stamp, true, false, errUnsettled},
		{"backwards with error", later, stamp, true, true, errUnsettled},
		{"missing time", stamp, "", true, false, errUnsettled},
		{"invalid time", stamp, "invalid", true, false, errUnsettled},
		{"invalid zone hour", stamp, "2026-03-20T13:14:00-24:00", true, false, errUnsettled},
		{"invalid zone minute", stamp, "2026-03-20T13:14:00-00:60", true, false, errUnsettled},
		{"invalid fractional separator", stamp, "2026-03-20T13:14:00,1Z", true, false, errUnsettled},
		{"invalid hour width", stamp, "2026-03-21T1:00:00Z", true, false, errUnsettled},
		{"invalid calendar date", stamp, "2026-04-31T13:14:00Z", true, false, errUnsettled},
		{"beyond nanoseconds", stamp, "2026-03-20T13:14:00.0000000011Z", true, false, errUnsettled},
		{"later with offset", stamp, "2026-03-20T15:14:01+02:00", true, false, nil},
		{"zero time", stamp, zero, true, false, errUnsettled},
		{"missing baseline", "", stamp, true, false, errUnsettled},
		{"invalid baseline", "invalid", stamp, true, false, errUnsettled},
		{"zero baseline", zero, stamp, true, false, errUnsettled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			before := journal.StartObservation{StartBaseline: tc.baseline, StartErrorWasEmpty: new(tc.wasClear)}

			state := plan.Snapshot{Status: "exited", StartedAt: tc.current, HasStateError: tc.hasError}
			if got := startOutcome(state, before); !errors.Is(got, tc.want) {
				t.Errorf("startOutcome() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRuntimeConfirmMissing(t *testing.T) {
	t.Parallel()

	partial := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("[]"))
	})

	for _, tc := range []struct {
		name string
		list any
		gone bool
	}{
		{"still listed", []container.Summary{{ID: testID}}, false},
		{"replacement", []container.Summary{{ID: strings.Repeat("b", 64)}}, true},
		{"invalid ID", []container.Summary{{ID: testID[:12]}}, false},
		{"null", []container.Summary(nil), false},
		{"partial", partial, false},
		{"unavailable", http.StatusServiceUnavailable, false},
		{"routing error", http.StatusNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			engine := runtimeWith(t,
				exchange{"HEAD /_ping", nil},
				exchange{getContainer, http.StatusNotFound},
				exchange{listContainers, tc.list},
			)
			// A cached list from an earlier resolution is never evidence.
			engine.inventory = []container.Summary{}

			if _, err := engine.Inspect(t.Context(), testID); err == nil || errors.Is(err, plan.ErrGone) != tc.gone {
				t.Fatalf("inspect returned %v, want gone=%t", err, tc.gone)
			}
		})
	}
}

func TestRuntimeRefusals(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		code    int
		refused bool
	}{
		{http.StatusBadRequest, true},
		{http.StatusUnauthorized, true},
		{http.StatusForbidden, true},
		{http.StatusNotFound, true},
		{http.StatusConflict, true},
		{http.StatusPreconditionFailed, true},
		{http.StatusTooManyRequests, true},
		{http.StatusRequestTimeout, false},
		{http.StatusInternalServerError, false},
		{http.StatusBadGateway, false},
		{http.StatusServiceUnavailable, false},
		{http.StatusGatewayTimeout, false},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			t.Parallel()

			engine := runtimeWith(t,
				exchange{"HEAD /_ping", nil},
				exchange{postContainer + "/stop?t=3", tc.code},
				exchange{postContainer + "/start", tc.code},
			)

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			err := engine.Stop(ctx, testID, 3*time.Second)
			if err == nil || errors.Is(err, plan.ErrRefused) != tc.refused || errors.Is(err, plan.ErrStartFailureReported) {
				t.Fatalf("stop returned %v, want refused=%t", err, tc.refused)
			}

			reported := tc.code == http.StatusInternalServerError

			err = engine.Start(ctx, testID)
			if err == nil || errors.Is(err, plan.ErrRefused) != tc.refused ||
				errors.Is(err, plan.ErrStartFailureReported) != reported {
				t.Fatalf("start returned %v, want refused=%t, failure reported=%t", err, tc.refused, reported)
			}
		})
	}
}

func TestRuntimeLostReply(t *testing.T) {
	t.Parallel()

	disconnect := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	engine := runtimeWith(t,
		// Negotiation failed, so Moby attempts the call at its default version.
		exchange{"HEAD /_ping", http.StatusForbidden},
		exchange{"GET /_ping", http.StatusForbidden},
		exchange{"POST /v" + client.MaxAPIVersion + "/containers/" + testID + "/start", disconnect},
		exchange{"HEAD /_ping", nil},
		exchange{postContainer + "/start", http.StatusConflict},
		exchange{postContainer + "/start", disconnect},
	)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	for _, refused := range []bool{false, true, false} {
		if err := engine.Start(ctx, testID); err == nil || errors.Is(err, plan.ErrRefused) != refused {
			t.Fatalf("start returned %v, want refused=%t", err, refused)
		}
	}
}

func TestRuntimeRejectsBeforeNetwork(t *testing.T) {
	t.Parallel()

	engine := runtimeWith(t)
	engine.self = strings.Repeat("a", 12)

	if _, err := engine.Inspect(t.Context(), "db"); !errors.Is(err, plan.ErrIdentity) {
		t.Errorf("inspect by name = %v", err)
	}

	var unknown journal.StartObservation
	if err := engine.AwaitSettled(t.Context(), testID, journal.Stopped, unknown); !errors.Is(err, errUnsettled) {
		t.Errorf("unexpected step = %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	expired, expire := context.WithTimeout(t.Context(), -time.Second)
	defer expire()

	stop := func(ctx context.Context, id string) error { return engine.Stop(ctx, id, time.Minute) }

	for _, change := range []func(context.Context, string) error{engine.Start, stop} {
		for _, id := range []string{"db", testID[:12], strings.Repeat("a", 64), testID + "/../db"} {
			if err := change(ctx, id); !errors.Is(err, plan.ErrIdentity) {
				t.Errorf("change %q = %v", id, err)
			}
		}

		if err := change(t.Context(), testID); !errors.Is(err, errDeadline) {
			t.Errorf("missing deadline = %v", err)
		}

		if err := change(expired, testID); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expired deadline = %v", err)
		}
	}
}

// Check the recorded ID and current state even after a start returned 500.
func TestRuntimeStartServerError(t *testing.T) {
	t.Parallel()

	stopped := container.InspectResponse{
		ID: testID, Name: "/db", Config: &container.Config{},
		State: &container.State{Status: container.StateExited, ExitCode: 128, Error: "port is already allocated"},
	}
	running := stopped
	running.State = &container.State{Status: container.StateRunning, Running: true}
	created := stopped
	created.State = &container.State{Status: container.StateCreated}
	restarting := stopped
	restarting.State = &container.State{Status: container.StateRestarting, Restarting: true}
	replaced := stopped
	replaced.ID = strings.Repeat("b", 64)
	engine := runtimeWith(t,
		exchange{"HEAD /_ping", nil},
		exchange{getContainer, replaced},
		exchange{getContainer, restarting},
		exchange{getContainer, stopped},
		exchange{getContainer, created},
		exchange{getContainer, running},
	)

	attempt := journal.StartObservation{StartFailureReported: true, StartErrorWasEmpty: new(false)}

	for _, want := range []error{plan.ErrIdentity, errUnsettled, plan.ErrRefused, plan.ErrRefused, nil} {
		if got := engine.AwaitSettled(t.Context(), testID, journal.Starting, attempt); !errors.Is(got, want) {
			t.Errorf("inspection after 500 = %v, want %v", got, want)
		}
	}
}

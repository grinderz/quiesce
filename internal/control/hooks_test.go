package control

import (
	"context"
	"encoding/base32"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/moby/moby/api/types/container"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
)

func TestTicketFormat(t *testing.T) {
	t.Parallel()

	ticket := NewTicket()
	if len(ticket) != 26 || !ValidTicket(ticket) {
		t.Fatal("expected a 26-character v1 ticket")
	}

	encoding := base32.StdEncoding.WithPadding(base32.NoPadding)

	raw, err := encoding.DecodeString(ticket)
	if err != nil || len(raw) != 16 || encoding.EncodeToString(raw) != ticket {
		t.Fatal("expected unpadded base32 encoding of 16 bytes")
	}

	// Older tickets used all five bits of the final character.
	if !ValidTicket(strings.Repeat("7", 26)) {
		t.Fatal("rejected a legacy ticket")
	}
}

func TestHookClient(t *testing.T) {
	t.Parallel()

	ticket := NewTicket()

	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.ContentLength != 0 || len(r.Header.Values(ticketHeader)) != 1 ||
			r.Header.Get(ticketHeader) != ticket || strings.Contains(r.RequestURI, ticket) {
			t.Error("expected a bodyless POST with one ticket in the header only")
		}

		switch r.RequestURI {
		case "/v1/begin/daily":
			if r.Header.Get(warningHeader) != "" {
				t.Error("only end should advertise warning support")
			}

			reply(w, http.StatusOK, hookReply{RunID: "run-one"})
		case "/v1/end/daily":
			if r.Header.Get(warningHeader) != "1" {
				t.Error("missing warning support on end")
			}

			reply(w, http.StatusOK, hookReply{Ended: true})
		default:
			t.Error("unexpected hook endpoint")
			http.NotFound(w, r)
		}
	})

	id, err := client.Begin(t.Context(), "daily", ticket)
	if err != nil || id != "run-one" {
		t.Fatalf("unexpected begin result, error %v", err)
	}

	if err := client.End(t.Context(), "daily", ticket); err != nil {
		t.Fatal(err)
	}

	for _, invalid := range []string{"", ticket[:25], ticket + "A", ticket + "\n", strings.Repeat("0", 26)} {
		if _, err := client.Begin(t.Context(), "daily", invalid); !errors.Is(err, errTicket) {
			t.Errorf("begin sent an invalid ticket, error %v", err)
		}

		if err := client.End(t.Context(), "daily", invalid); !errors.Is(err, errTicket) {
			t.Errorf("end sent an invalid ticket, error %v", err)
		}
	}
}

// Only an explicit rejection permits cleanup without a matching end.
// A conflict with another meaning or a malformed success is inconclusive.
func TestHookClientErrors(t *testing.T) {
	t.Parallel()

	ticket := NewTicket()

	for _, tc := range []struct {
		name     string
		code     int
		body     any
		rejected bool
	}{
		{"rejected", http.StatusConflict, APIError{ErrRejected.Error()}, true},
		{"other conflict", http.StatusConflict, APIError{"unknown failure"}, false},
		{"other status", http.StatusServiceUnavailable, APIError{ErrRejected.Error()}, false},
		{"reflected error", http.StatusConflict, APIError{"bad token " + ticket}, false},
		{"reflected ID", http.StatusOK, hookReply{RunID: "reflected-" + ticket}, false},
		{"reflected warning", http.StatusOK, hookReply{Ended: true, Warning: ticket}, false},
		{"missing fields", http.StatusOK, hookReply{}, false},
		{"ambiguous fields", http.StatusOK, hookReply{RunID: "unexpected", Ended: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
				reply(w, tc.code, tc.body)
			})

			id, err := client.Begin(t.Context(), "daily", ticket)
			if id != "" || err == nil || errors.Is(err, ErrRejected) != tc.rejected ||
				strings.Contains(err.Error(), ticket) {
				t.Fatal("begin misclassified a failure or disclosed the ticket")
			}

			if err := client.End(t.Context(), "daily", ticket); err == nil || strings.Contains(err.Error(), ticket) {
				t.Fatal("end accepted an invalid response or disclosed the ticket")
			}
		})
	}
}

func hookConfig(t *testing.T, engine string) *config.Config {
	t.Helper()

	cfg, err := config.Decode(strings.NewReader(fmt.Sprintf(`version: 1
state_dir: %q
docker: {socket: %q}
targets:
  db: {docker: {container: db}}
plans:
  daily: {targets: [db], hook_owner: {docker: {container: backup}}}
  manual: {targets: [db]}
`, filepath.Join(t.TempDir(), "state"), engine)))
	if err != nil {
		t.Fatal(err)
	}

	return cfg
}

func TestHookRequestValidation(t *testing.T) {
	t.Parallel()
	cfg := hookConfig(t, filepath.Join(t.TempDir(), "missing.sock"))
	api := handler{cfg: cfg, manage: &manager{cfg: cfg}}
	ticket := NewTicket()

	for _, tc := range []struct {
		path, body string
		headers    []string
		want       int
	}{
		{"/v1/begin/daily", "", nil, http.StatusBadRequest},
		{"/v1/end/daily", "", []string{"invalid"}, http.StatusBadRequest},
		{"/v1/end/daily", "", []string{ticket, ticket}, http.StatusBadRequest},
		{"/v1/begin/", "", []string{ticket}, http.StatusBadRequest},
		{"/v1/begin/daily/job", "", []string{ticket}, http.StatusBadRequest},
		{"/v1/begin/daily?q=x", "", []string{ticket}, http.StatusBadRequest},
		{"/v1/begin/daily", "{}", []string{ticket}, http.StatusBadRequest},
		{"/v1/status", "", []string{ticket}, http.StatusNotFound},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(tc.body))
		for _, header := range tc.headers {
			req.Header.Add(ticketHeader, header)
		}

		out := httptest.NewRecorder()
		api.ServeHTTP(out, req)

		if out.Code != tc.want || strings.Contains(out.Body.String(), ticket) {
			t.Errorf("%s returned %d, want %d without a ticket", tc.path, out.Code, tc.want)
		}
	}

	client := testClient(t, api.ServeHTTP)
	for _, plan := range []string{"unknown", "manual", "daily"} {
		id, err := client.Begin(t.Context(), plan, ticket)
		if id != "" || !errors.Is(err, ErrRejected) || strings.Contains(err.Error(), cfg.DockerSocket) {
			t.Errorf("expected safe rejection for %s", plan)
		}
	}

	readonly := testClient(t, handler{cfg: cfg}.ServeHTTP)
	if _, err := readonly.Begin(t.Context(), "daily", ticket); !errors.Is(err, ErrRejected) {
		t.Errorf("read-only begin got %v, want a definite rejection", err)
	}

	if err := readonly.End(t.Context(), "daily", ticket); err == nil || !strings.Contains(err.Error(), "HTTP 405") {
		t.Errorf("read-only end got %v, want HTTP 405", err)
	}
}

func hookEngine(t *testing.T, changed *atomic.Bool) string {
	t.Helper()

	database := strings.Repeat("a", 64)
	owner := strings.Repeat("b", 64)

	const prefix = "GET /v1.47/containers/"

	engine := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.RequestURI {
		case "HEAD /_ping":
			w.Header().Set("Api-Version", "1.47")
		case prefix + "json?all=1":
			reply(w, http.StatusOK, []container.Summary{
				{ID: database, Names: []string{"/db"}}, {ID: owner, Names: []string{"/backup"}},
			})
		case prefix + database + "/json":
			state := &container.State{Status: container.StateExited, StartedAt: "2026-01-01T10:00:00Z"}
			if changed != nil && changed.Load() {
				// The initially stopped service ran and exited again.
				state.StartedAt = "2026-01-01T10:01:00Z"
			}

			reply(w, http.StatusOK, container.InspectResponse{
				ID: database, Name: "/db", Config: &container.Config{},
				State: state,
			})
		case prefix + owner + "/json":
			reply(w, http.StatusOK, container.InspectResponse{
				ID: owner, Name: "/backup", Config: &container.Config{},
				State: &container.State{
					Status:    container.StateRunning,
					Running:   true,
					StartedAt: "2026-01-01T10:00:00Z",
				},
			})
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
		}
	})

	return engine.Socket
}

// Older clients silently ignore the warning field in a successful response.
func legacyClient(t *testing.T, api handler) Client {
	t.Helper()

	return testClient(t, func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(warningHeader)
		api.ServeHTTP(w, r)
	})
}

func TestManagedEndDisconnected(t *testing.T) {
	t.Parallel()

	var changed atomic.Bool

	cfg := hookConfig(t, hookEngine(t, &changed))
	api := handler{cfg: cfg, manage: &manager{cfg: cfg}}
	client := testClient(t, api.ServeHTTP)
	ticket := NewTicket()

	if _, err := client.Begin(t.Context(), "daily", ticket); err != nil {
		t.Fatal(err)
	}

	// The daemon got the whole request but the caller disconnected while
	// waiting behind the owner check. A wrong ticket still proves nothing.
	disconnected := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		cancel()
		api.ServeHTTP(w, r.WithContext(ctx))
	})
	if err := disconnected.End(t.Context(), "daily", NewTicket()); err == nil {
		t.Fatal("accepted a different ticket")
	}

	if err := api.manage.recover(t.Context()); !errors.Is(err, coordinator.ErrUnconfirmed) {
		t.Fatalf("released a live owner after an invalid end: %v", err)
	}

	if err := disconnected.End(t.Context(), "daily", ticket); err == nil || IsEndWarning(err) {
		t.Fatalf("acknowledged unfinished recovery: %v", err)
	}

	status, err := client.Status(t.Context())
	if err != nil || status.Phase != "backup_ended" || status.Warning != "" {
		t.Fatalf("lost confirmed end: %+v, %v", status, err)
	}

	// The new worker must inspect even a target that was initially stopped.
	changed.Store(true)

	fresh := manager{cfg: cfg}
	if err := fresh.recover(t.Context()); !errors.Is(err, coordinator.ErrInconsistent) {
		t.Fatalf("missed change after disconnect: %v", err)
	}

	err = client.End(t.Context(), "daily", ticket)
	if !IsEndWarning(err) || !strings.Contains(err.Error(), "db changed") {
		t.Fatalf("lost finding on replay: %v", err)
	}
}

func TestManagedEndCleanupFailure(t *testing.T) {
	t.Parallel()

	warning := &coordinator.InconsistencyError{Warning: "db changed"}
	if recoveryWarning(errors.Join(warning, nil)) == nil {
		t.Fatal("lost warning after successful cleanup")
	}

	failure := errors.Join(warning, errors.New("close failed"))
	if recoveryWarning(errors.Join(failure, nil)) != nil {
		t.Fatal("cleanup failure would be acknowledged as a warning")
	}
}

func TestManagedEndWarning(t *testing.T) {
	t.Parallel()

	var changed atomic.Bool

	cfg := hookConfig(t, hookEngine(t, &changed))
	api := handler{cfg: cfg, manage: &manager{cfg: cfg}}
	client := testClient(t, api.ServeHTTP)
	ticket := NewTicket()

	if _, err := client.Begin(t.Context(), "daily", ticket); err != nil {
		t.Fatal(err)
	}

	changed.Store(true)

	err := legacyClient(t, api).End(t.Context(), "daily", ticket)
	if !errors.Is(err, errRequest) || !strings.Contains(err.Error(), "HTTP 409") ||
		!strings.Contains(err.Error(), "updated client") || !strings.Contains(err.Error(), "db changed") {
		t.Fatalf("legacy end should fail and explain how to retry, got %v", err)
	}

	if status, err := client.Status(t.Context()); err != nil || status.Phase != "idle" {
		t.Fatalf("legacy end did not finish recovery, got %q, %v", status.Phase, err)
	}

	// The updated client can retrieve the warning using the retained ticket.
	err = client.End(t.Context(), "daily", ticket)
	if !IsEndWarning(err) || !strings.Contains(err.Error(), "db changed") {
		t.Fatalf("retry lost the warning, got %v", err)
	}
}

// The database was stopped before the backup, so no Docker mutations are
// permitted. Its plan still needs a reservation until the correct hook ends it.
func TestManagedHooks(t *testing.T) {
	t.Parallel()

	cfg := hookConfig(t, hookEngine(t, nil))
	api := handler{cfg: cfg, manage: &manager{cfg: cfg}}
	client := testClient(t, api.ServeHTTP)
	ticket := NewTicket()

	id, err := client.Begin(t.Context(), "daily", ticket)
	if err != nil || id == "" || id == ticket {
		t.Fatalf("unexpected begin response, error %v", err)
	}

	if _, err := client.Begin(t.Context(), "daily", NewTicket()); !errors.Is(err, ErrRejected) {
		t.Errorf("overlapping begin got %v", err)
	}

	if err := api.manage.recover(t.Context()); !errors.Is(err, coordinator.ErrUnconfirmed) {
		t.Errorf("recovery while owner is running got %v", err)
	}

	if err := client.End(t.Context(), "daily", NewTicket()); err == nil || errors.Is(err, ErrRejected) {
		t.Errorf("unrelated ticket got %v", err)
	}

	if err := client.End(t.Context(), "manual", ticket); err == nil {
		t.Error("ticket ended a different plan")
	}

	status, err := client.Status(t.Context())
	if err != nil || status.RunID != id || status.Phase != journal.BackingUp || len(status.Pending) != 0 {
		t.Fatalf("expected the original reservation with no pending starts, error %v", err)
	}

	for _, caller := range []Client{legacyClient(t, api), client} {
		if err := caller.End(t.Context(), "daily", ticket); err != nil {
			t.Fatalf("end or retry failed: %v", err)
		}
	}

	if status, err := client.Status(t.Context()); err != nil || status.Phase != "idle" {
		t.Errorf("expected idle after end, got phase %q and error %v", status.Phase, err)
	}
}

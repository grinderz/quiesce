package control

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"github.com/grinderz/quiesce/internal/journal"
)

// Inspect can reject an ID before the coordinator receives a snapshot.
// Exercise the real adapter so its error reaches the final readiness check.
func TestFinalInspectIdentity(t *testing.T) {
	t.Parallel()

	database := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, id string
		pending  []string
		message  string
	}{
		{"replacement", strings.Repeat("b", 64), []string{"db"}, "db is no longer ready"},
		{"missing ID", "", nil, ""},
		{"truncated ID", database[:12], nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := hookConfig(t, identityEngine(t, database, tc.id))
			store, err := journal.Lock(cfg.StateDir)
			if err != nil {
				t.Fatal(err)
			}

			err = store.Save(&journal.Run{
				Version: journal.Version, RunID: "run", StartedAt: time.Now(), Phase: journal.Resuming, Plan: "daily",
				Owner:      &journal.Owner{ContainerID: strings.Repeat("c", 64), StartedAt: time.Now()},
				TicketHash: strings.Repeat("d", 64),
				Targets: []journal.Target{{
					Name: "db", ContainerID: database, ContainerName: "db", Before: "running", Step: journal.Started,
					Ready: "running", StopTimeout: time.Minute, ReadyTimeout: time.Minute, ExitCodes: []int{0},
				}},
			})
			if err := errors.Join(err, store.Close()); err != nil {
				t.Fatal(err)
			}

			worker := &manager{cfg: cfg}
			if err := worker.recover(t.Context()); err == nil {
				t.Fatal("completed recovery after an invalid final inspection")
			}

			status, err := ReadStatus(cfg.StateDir)
			if err != nil || status.Phase != journal.Resuming || !slices.Equal(status.Pending, tc.pending) ||
				status.Error != tc.message {
				t.Fatalf("unexpected status %+v, error %v", status, err)
			}

			if err := worker.recover(t.Context()); err != nil {
				t.Fatalf("retry with original ID: %v", err)
			}
		})
	}
}

func identityEngine(t *testing.T, database, final string) string {
	t.Helper()

	var reads atomic.Int32

	return testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "HEAD /_ping":
			w.Header().Set("Api-Version", "1.47")
		case "GET /v1.47/containers/" + database + "/json":
			id := database
			if reads.Add(1) == 2 {
				// The first read established readiness. Fail only the final check.
				id = final
			}

			reply(w, http.StatusOK, container.InspectResponse{
				ID: id, Name: "/db", Config: &container.Config{},
				State: &container.State{Status: container.StateRunning, Running: true},
			})
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
		}
	}).Socket
}

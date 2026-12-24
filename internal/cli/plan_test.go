package cli_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"github.com/grinderz/quiesce/internal/cli"
)

func TestPlan(t *testing.T) {
	t.Parallel()

	const (
		config = `version: 1
docker: {socket: %q}
targets:
  db: {docker: {compose: {project: reader, service: db}}, ready: healthy}
  app: {docker: {container: news}, requires: [db]}
  dump: {docker: {container: backup}, requires: [db]}
plans:
  appdata: {targets: [app, db, dump], hook_owner: {docker: {container: backrest}}}
`
		table = `Target Container State Health Stop wave Start wave Ready
app news running - 1 2 running
db postgres running healthy 2 1 healthy
dump backup exited - - - skipped`
	)

	const containers = "GET /v1.47/containers/"

	id := strings.Repeat("a", 64)
	missing := map[string]any{"HEAD /_ping": nil, containers + "json?all=1": []container.Summary{}}
	gone := map[string]any{
		"HEAD /_ping": nil, containers + "json?all=1": []container.Summary{{ID: id, Names: []string{"/news"}}},
		containers + id + "/json": http.StatusNotFound,
	}

	for _, tc := range []struct {
		name, plan, input, wantErr string
		replies                    map[string]any
	}{
		{"preview", "appdata", config, "", dockerReplies()},
		{"zero matches", "appdata", config, "found 0", missing},
		{"removed after listing", "appdata", config, "inspect container", gone},
		{"list denied", "appdata", config, "list Docker containers", map[string]any{
			"HEAD /_ping": nil, containers + "json?all=1": http.StatusForbidden,
		}},
		{"unknown plan", "other", config, "unknown plan", nil},
		{"invalid config", "appdata", config + "typo: abc", "typo", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			cmd := cli.NewRoot()
			cmd.SetArgs([]string{"plan", tc.plan, "--config", "-"})
			cmd.SetIn(strings.NewReader(fmt.Sprintf(tc.input, dockerSocket(t, tc.replies))))
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)

			err := cmd.Execute()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(stderr.String(), tc.wantErr) || stdout.Len() > 0 {
					t.Fatalf(
						"error %v, stdout %q, stderr %q, want %q",
						err,
						stdout.String(),
						stderr.String(),
						tc.wantErr,
					)
				}

				return
			}

			if err != nil || stderr.Len() > 0 {
				t.Fatalf("error %v, stderr %q", err, stderr.String())
			}

			lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
			for i, line := range lines {
				lines[i] = strings.Join(strings.Fields(line), " ")
			}

			if !strings.Contains(strings.Join(lines, "\n"), table) ||
				!strings.Contains(stdout.String(), "backrest (running)") {
				t.Errorf("expected table %q, got %q", table, stdout.String())
			}
		})
	}
}

func dockerReplies() map[string]any {
	const prefix = "GET /v1.47/containers/"

	replies := map[string]any{"HEAD /_ping": nil}

	names := []string{"postgres", "news", "backup", "backrest"}

	list := make([]container.Summary, len(names))
	for index, name := range names {
		id := strings.Repeat(fmt.Sprintf("%x", index+1), 64)
		cfg := &container.Config{}
		state := &container.State{Status: container.StateRunning, Running: true}

		switch name {
		case "postgres":
			cfg.Labels = map[string]string{"com.docker.compose.project": "reader", "com.docker.compose.service": "db"}
			cfg.Healthcheck = &container.HealthConfig{Test: []string{"CMD", "pg_isready"}}
			state.Health = &container.Health{Status: container.Healthy}
		case "backup":
			state = &container.State{Status: container.StateExited}
		}

		list[index] = container.Summary{ID: id, Names: []string{"/" + name}, Labels: cfg.Labels, State: state.Status}
		replies[prefix+id+"/json"] = container.InspectResponse{ID: id, Name: "/" + name, Config: cfg, State: state}
	}

	replies[prefix+"json?all=1"] = list

	return replies
}

// Every expected method and URI is allowed exactly once.
func dockerSocket(t *testing.T, replies map[string]any) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "d.sock")

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	if err != nil {
		t.Fatal(err)
	}

	var lock sync.Mutex

	server := &http.Server{
		ReadHeaderTimeout: time.Second,
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew && replies == nil {
				t.Error("Docker socket opened before validation passed")
			}
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Method + " " + r.RequestURI

			lock.Lock()
			body, ok := replies[key]
			delete(replies, key)
			lock.Unlock()

			if !ok {
				t.Errorf("unexpected Docker request %s", key)
				http.NotFound(w, r)

				return
			}

			if code, failed := body.(int); failed {
				http.Error(w, http.StatusText(code), code)
				return
			}

			if r.Method == http.MethodHead {
				w.Header().Set("Api-Version", "1.47")
				return
			}

			w.Header().Set("Content-Type", "application/json")

			if handler, ok := body.(http.HandlerFunc); ok {
				handler(w, r)
				return
			}

			if err := json.NewEncoder(w).Encode(body); err != nil {
				t.Error(err)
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

		for key := range replies {
			t.Errorf("missing Docker request %s", key)
		}
	})

	return path
}

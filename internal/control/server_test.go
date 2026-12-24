package control

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/config"
)

func TestReadOnlyAPI(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	api := handler{cfg: &config.Config{
		StateDir:     filepath.Join(dir, "state"),
		DockerSocket: filepath.Join(dir, "private-engine.sock"),
		Plans:        map[string]config.Plan{"daily": {Targets: []string{"db"}}},
		Targets:      map[string]config.Target{"db": {Docker: config.Selector{Container: new("db")}}},
	}}

	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/v1/status", "", http.StatusOK},
		{"POST", "/v1/status", "", http.StatusMethodNotAllowed},
		{"HEAD", "/v1/plans/daily", "", http.StatusMethodNotAllowed},
		{"GET", "/v1/status?state_dir=/tmp", "", http.StatusBadRequest},
		{"GET", "/v1/plans/daily", `{"targets":["web"]}`, http.StatusBadRequest},
		{"GET", "/v1/plans/daily%2Fdb", "", http.StatusBadRequest},
		{"GET", "/v1/plans/other", "", http.StatusNotFound},
		{"GET", "/v1/plans/daily/start", "", http.StatusNotFound},
		{"GET", "/v1/begin", "", http.StatusNotFound},
		{"GET", "/v1/plans/daily", "", http.StatusBadGateway},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(tc.body))
			out := httptest.NewRecorder()
			api.ServeHTTP(out, req)

			if out.Code != tc.want || out.Header().Get("Content-Type") != "application/json" ||
				!json.Valid(out.Body.Bytes()) {
				t.Fatalf("got %d %v %q, want %d with JSON", out.Code, out.Header(), out.Body, tc.want)
			}

			if tc.want == http.StatusMethodNotAllowed && out.Header().Get("Allow") != http.MethodGet {
				t.Errorf("wrong list of allowed methods: %v", out.Header())
			}

			if strings.Contains(out.Body.String(), dir) {
				t.Errorf("private path leaked: %s", out.Body)
			}
		})
	}
}

func TestServeRejectsExistingFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "control.sock")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{ControlSocket: path}
	if err := Serve(t.Context(), cfg, io.Discard); err == nil {
		t.Fatal("daemon took over an existing file")
	}

	if data, err := os.ReadFile(path); err != nil || string(data) != "existing" {
		t.Errorf("file changed: %q, %v", data, err)
	}
}

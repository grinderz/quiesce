package control

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testClient(t *testing.T, handler http.HandlerFunc) Client {
	t.Helper()

	path := filepath.Join(t.TempDir(), "c.sock")

	listener, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}

	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()

	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Error(err)
		}

		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})

	return Client{Socket: path}
}

func TestClientStatusErrors(t *testing.T) {
	t.Parallel()

	const jsonType = "application/json"

	for _, tc := range []struct {
		name, contentType, body string
		code                    int
		want                    error
	}{
		{"empty", jsonType, "", http.StatusOK, errResponse},
		{"null", jsonType, "null", http.StatusOK, errResponse},
		{"missing phase", jsonType, "{}", http.StatusOK, errResponse},
		{"trailing data", jsonType, `{"phase":"idle"}{}`, http.StatusOK, errResponse},
		{"wrong type", "text/plain", `{"phase":"idle"}`, http.StatusOK, errResponse},
		{"too big", jsonType, strings.Repeat("x", maxResponseBytes+1), http.StatusOK, errResponse},
		{"bad error", jsonType, "{}", http.StatusForbidden, errResponse},
		{"redirect", jsonType, `{"error":"redirect"}`, http.StatusFound, errRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.RequestURI != statusPath {
					t.Errorf("unexpected request %s %s", r.Method, r.RequestURI)
				}

				if tc.code == http.StatusFound {
					w.Header().Set("Location", "/elsewhere")
				}

				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.code)

				if _, err := io.WriteString(w, tc.body); err != nil {
					t.Error(err)
				}
			})

			if _, err := client.Status(t.Context()); !errors.Is(err, tc.want) {
				t.Errorf("Status() error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestClientPlan(t *testing.T) {
	t.Parallel()

	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")

		switch r.RequestURI {
		case planPrefix + "a%2Fb%3Ftest":
			w.WriteHeader(http.StatusNotFound)

			if _, err := io.WriteString(w, `{"error":"unknown plan"}`); err != nil {
				t.Error(err)
			}
		case planPrefix + "empty":
			if _, err := io.WriteString(w, `{"rows":[]}`); err != nil {
				t.Error(err)
			}
		default:
			t.Errorf("unexpected URI %s", r.RequestURI)
		}
	})

	_, err := client.Plan(t.Context(), "a/b?test")
	if !errors.Is(err, errRequest) || !strings.Contains(err.Error(), "unknown plan") {
		t.Errorf("unexpected daemon error %v", err)
	}

	if _, err := client.Plan(t.Context(), "empty"); !errors.Is(err, errResponse) {
		t.Errorf("invalid preview error = %v", err)
	}
}

func TestClientTransport(t *testing.T) {
	t.Parallel()

	for _, path := range []string{"", "relative.sock"} {
		if _, err := (Client{Socket: path}).Status(t.Context()); !errors.Is(err, errClientSocket) {
			t.Errorf("socket %q error = %v", path, err)
		}
	}

	client := Client{Socket: filepath.Join(t.TempDir(), "missing.sock")}
	if _, err := client.Status(t.Context()); err == nil || !strings.Contains(err.Error(), client.Socket) {
		t.Errorf("missing socket error = %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := client.Status(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation error = %v", err)
	}
}

package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/docker"
	"github.com/grinderz/quiesce/internal/plan"
)

// Serve holds a fixed configuration for the lifetime of the listener.
// Neither startup nor a status request requires a running Docker Engine.
func Serve(ctx context.Context, cfg *config.Config, log io.Writer) error {
	return serve(ctx, cfg, log, nil)
}

func serve(ctx context.Context, cfg *config.Config, log io.Writer, manage *manager) error {
	const (
		headerTimeout   = 2 * time.Second
		shutdownTimeout = 5 * time.Second
		maxHeaders      = 8 << 10
	)

	bind := listen
	if manage != nil {
		bind = listenManaged
	}

	listener, err := bind(ctx, cfg.ControlSocket)
	if err != nil {
		return err
	}

	if _, err := fmt.Fprintf(log, "Listening on %s\n", cfg.ControlSocket); err != nil {
		return fmt.Errorf("report listener: %w", errors.Join(err, listener.Close()))
	}

	if manage != nil {
		watchCtx, cancel := context.WithCancel(ctx)

		done := make(chan struct{})
		go func() {
			defer close(done)

			manage.watch(watchCtx)
		}()

		defer func() {
			cancel()
			<-done
		}()
	}

	server := &http.Server{
		Handler:                      handler{cfg: cfg, manage: manage},
		BaseContext:                  func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout:            headerTimeout,
		ReadTimeout:                  headerTimeout,
		WriteTimeout:                 requestTimeout + headerTimeout,
		IdleTimeout:                  headerTimeout,
		MaxHeaderBytes:               maxHeaders,
		DisableGeneralOptionsHandler: true,
	}

	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	select {
	case err := <-done:
		return fmt.Errorf("serve control socket: %w", errors.Join(err, server.Close()))
	case <-ctx.Done():
		// Cancel in-flight Docker calls through BaseContext, then let
		// handlers finish writing or close outstanding connections.
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()

		err := server.Shutdown(shutdown)
		if err != nil {
			err = errors.Join(err, server.Close())
		}

		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}

		if err != nil {
			return fmt.Errorf("stop control server: %w", err)
		}

		return nil
	}
}

type handler struct {
	manage *manager
	cfg    *config.Config
}

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && (r.Method != http.MethodPost || h.manage == nil) {
		// A read-only daemon cannot have granted this begin. Only an explicit
		// rejection lets the client discard its newly created ticket.
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, beginPrefix) {
			reject(w)
			return
		}

		w.Header().Set("Allow", http.MethodGet)
		reply(w, http.StatusMethodNotAllowed, APIError{"only GET is supported"})

		return
	}

	// Only canonical paths are accepted. Clients cannot supply configuration,
	// a journal path, selectors or Docker API arguments.
	if r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.RequestURI != r.URL.Path {
		reply(w, http.StatusBadRequest, APIError{"expected a plain path without a query or body"})
		return
	}

	if r.Method == http.MethodPost {
		h.manage.handle(w, r)
		return
	}

	if r.URL.Path == statusPath {
		status, err := ReadStatus(h.cfg.StateDir)
		if err != nil {
			reply(w, http.StatusInternalServerError, APIError{"cannot read the daemon journal"})
			return
		}

		reply(w, http.StatusOK, status)

		return
	}

	name, ok := strings.CutPrefix(r.URL.Path, planPrefix)
	if !ok || name == "" || strings.Contains(name, "/") {
		reply(w, http.StatusNotFound, APIError{"unknown endpoint"})
		return
	}

	if _, exists := h.cfg.Plans[name]; !exists {
		reply(w, http.StatusNotFound, APIError{"unknown plan"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	preview, err := InspectPlan(ctx, h.cfg, name)
	switch {
	case err == nil:
		reply(w, http.StatusOK, preview)
	case errors.Is(err, context.DeadlineExceeded):
		reply(w, http.StatusGatewayTimeout, APIError{"Docker inspection timed out"})
	case errors.Is(err, plan.ErrUnsafe), errors.Is(err, docker.ErrSelector):
		reply(w, http.StatusConflict, APIError{err.Error()})
	default:
		// Docker errors can contain private paths, host details or raw API responses.
		reply(w, http.StatusBadGateway, APIError{"Docker inspection failed"})
	}
}

func reply(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)

	if err := json.NewEncoder(w).Encode(body); err != nil {
		// The headers are committed. Abort the incomplete response.
		panic(http.ErrAbortHandler)
	}
}

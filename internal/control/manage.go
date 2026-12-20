package control

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/docker"
	"github.com/grinderz/quiesce/internal/journal"
)

var errHookPlan = errors.New("expected a configured plan with a hook owner")

type manager struct {
	mu     sync.Mutex
	cfg    *config.Config
	logger *slog.Logger
}

// Manage explicitly enables Docker changes. The read-only server never
// opens the journal for writing or runs an automatic recovery.
func Manage(ctx context.Context, cfg *config.Config, log io.Writer) error {
	store, err := journal.Lock(cfg.StateDir)
	if err != nil {
		return err
	}

	if err := store.Close(); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(log, nil))

	return serve(ctx, cfg, log, &manager{cfg: cfg, logger: logger})
}

// Each call uses a fresh Docker inventory. Recovery uses only the IDs in
// the locked record, including after a change to the YAML file.
func (m *manager) recover(ctx context.Context) error {
	if _, err := journal.Read(m.cfg.StateDir); err != nil {
		if errors.Is(err, journal.ErrIdle) {
			return nil
		}

		return err
	}

	if !m.mu.TryLock() {
		return nil
	}
	defer m.mu.Unlock()

	runtime, err := docker.NewRuntime(m.cfg.DockerSocket)
	if err != nil {
		return err
	}

	err = (coordinator.Coordinator{Runtime: runtime}).Recover(ctx, m.cfg.StateDir)

	return errors.Join(err, runtime.Close())
}

// watch logs each distinct recovery problem once. A persistent failure
// would otherwise repeat the same warning every few seconds.
func (m *manager) watch(ctx context.Context) {
	const (
		poll  = 2 * time.Second
		retry = 5 * time.Second
	)

	var last string

	for ctx.Err() == nil {
		delay := poll

		err := m.recover(ctx)
		if message := errorText(err); !errors.Is(err, journal.ErrBusy) && message != last {
			last = message

			switch {
			case err == nil, ctx.Err() != nil, message == coordinator.ErrUnconfirmed.Error():
				// An active backup with a live owner is the normal waiting state.
			case recoveryWarning(err) != nil:
				m.logger.WarnContext(ctx, "Recovered, backup may be inconsistent", "error", err)
			default:
				m.logger.WarnContext(ctx, "Recovery pending", "error", err)
			}
		}

		if err != nil && !errors.Is(err, coordinator.ErrUnconfirmed) && !errors.Is(err, journal.ErrBusy) {
			delay = retry
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}

	return err.Error()
}

func (m *manager) handle(w http.ResponseWriter, r *http.Request) {
	name, begin := strings.CutPrefix(r.URL.Path, beginPrefix)
	if !begin {
		var end bool

		name, end = strings.CutPrefix(r.URL.Path, endPrefix)
		if !end {
			reply(w, http.StatusNotFound, APIError{"unknown endpoint"})
			return
		}
	}

	ticket := r.Header.Get(ticketHeader)
	if name == "" || strings.Contains(name, "/") || len(r.Header.Values(ticketHeader)) != 1 || !ValidTicket(ticket) {
		reply(w, http.StatusBadRequest, APIError{"expected one plan and a private ticket"})
		return
	}

	// Stop/start and readiness have independent deadlines on each target.
	// The preview write deadline would drop the response on longer plans.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil {
		reply(w, http.StatusInternalServerError, APIError{"cannot configure hook deadline"})
		return
	}

	if begin {
		m.begin(r.Context(), w, name, ticket)
		return
	}

	accept := r.Header.Values(warningHeader)
	m.end(r.Context(), w, name, ticket, len(accept) == 1 && accept[0] == "1")
}

func recoveryWarning(err error) *coordinator.InconsistencyError {
	var warning *coordinator.InconsistencyError
	if errors.As(err, &warning) && !hasMultipleCauses(err) {
		return warning
	}

	return nil
}

func (m *manager) report(ctx context.Context, operation, plan string, err error) {
	if m.logger == nil || err == nil {
		return
	}

	message := "Hook failed"
	if recoveryWarning(err) != nil {
		message = "Recovered, backup may be inconsistent"
	}

	m.logger.WarnContext(ctx, message, "operation", operation, "plan", plan, "error", err)
}

func reject(w http.ResponseWriter) {
	reply(w, http.StatusConflict, APIError{ErrRejected.Error()})
}

func (m *manager) begin(ctx context.Context, w http.ResponseWriter, name, ticket string) {
	spec, ok := m.cfg.Plans[name]
	if !ok || spec.HookOwner == nil {
		m.report(ctx, "begin", name, errHookPlan)
		reject(w)

		return
	}

	if !m.mu.TryLock() {
		m.report(ctx, "begin", name, journal.ErrBusy)
		reject(w)

		return
	}
	defer m.mu.Unlock()

	runtime, err := docker.NewRuntime(m.cfg.DockerSocket)
	if err != nil {
		m.report(ctx, "begin", name, err)
		reject(w)

		return
	}

	id, err := (coordinator.Coordinator{Runtime: runtime}).Begin(ctx, m.cfg, name, ticket)
	// Closing the Docker client changes no container. Report the error
	// without turning an existing grant into a failed begin.
	m.report(ctx, "begin", name, errors.Join(err, runtime.Close()))

	if err != nil {
		// Only a definite rejection or a completed rollback lets the
		// client discard its ticket without a matching end.
		if _, readErr := journal.Read(m.cfg.StateDir); id == "" || errors.Is(readErr, journal.ErrIdle) {
			reject(w)
			return
		}

		reply(w, http.StatusServiceUnavailable, APIError{"preparation incomplete, check status"})

		return
	}

	reply(w, http.StatusOK, hookReply{RunID: id})
}

func (m *manager) end(ctx context.Context, w http.ResponseWriter, name, ticket string, acceptsWarning bool) {
	// An end hook must not lose the race with a routine owner check.
	m.mu.Lock()
	defer m.mu.Unlock()

	runtime, err := docker.NewRuntime(m.cfg.DockerSocket)
	if err == nil {
		err = (coordinator.Coordinator{Runtime: runtime}).End(ctx, m.cfg.StateDir, name, ticket)
		err = errors.Join(err, runtime.Close())
	}

	m.report(ctx, "end", name, err)

	warning := recoveryWarning(err)
	switch {
	case errors.Is(err, coordinator.ErrTicket):
		reply(w, http.StatusConflict, APIError{coordinator.ErrTicket.Error()})
	case warning != nil:
		// Early v1 clients ignore unknown JSON fields. A non-OK response
		// preserves their ticket so an updated client can read the receipt.
		if !acceptsWarning {
			message := warning.Error() + ". Retry end with an updated client and the same ticket."
			reply(w, http.StatusConflict, APIError{message})

			return
		}

		reply(w, http.StatusOK, hookReply{Ended: true, Warning: warning.Warning})
	case err != nil:
		reply(w, http.StatusServiceUnavailable, APIError{"recovery incomplete, check status"})
	default:
		reply(w, http.StatusOK, hookReply{Ended: true})
	}
}

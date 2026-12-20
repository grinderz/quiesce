package docker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

var (
	errDeadline  = errors.New("container changes require an operation deadline")
	errUnsettled = errors.New("previous Docker change has no confirmed outcome")
)

// Runtime extends read-only inspection for a single coordinator operation.
// Create a fresh instance for each preparation to discard the old inventory.
type Runtime struct {
	*Inspector
}

func NewRuntime(socket string) (*Runtime, error) {
	inspector, err := New(socket)
	if err != nil {
		return nil, err
	}

	return &Runtime{Inspector: inspector}, nil
}

// Inspect follows the ID captured in the journal even if the name changed.
func (rt *Runtime) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	return rt.inspect(ctx, id, nil)
}

// Stop asks Docker to wait up to timeout before it kills the container.
// Docker replies only after that, so the context deadline must be later.
func (rt *Runtime) Stop(ctx context.Context, id string, timeout time.Duration) error {
	left, err := rt.remaining(ctx, id)
	if err != nil {
		return err
	}

	timeout = min(timeout, left)
	if timeout <= 0 {
		return fmt.Errorf("container change: %w", context.DeadlineExceeded)
	}

	// Docker accepts whole seconds. Round up since zero forces an immediate kill.
	seconds := int((timeout-1)/time.Second) + 1

	ctx, code := withStatus(ctx)
	if _, err := rt.engine.ContainerStop(ctx, id, client.ContainerStopOptions{Timeout: &seconds}); err != nil {
		return requestError("stop", id, *code, err)
	}

	return nil
}

func (rt *Runtime) Start(ctx context.Context, id string) error {
	if _, err := rt.remaining(ctx, id); err != nil {
		return err
	}

	ctx, code := withStatus(ctx)
	if _, err := rt.engine.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		// This assumes a direct Docker Engine socket. An intermediary
		// could send its own 500 while the request is still in flight.
		if *code == http.StatusInternalServerError {
			return fmt.Errorf("%w: start Docker container %s: %w", plan.ErrStartFailureReported, id, err)
		}

		return requestError("start", id, *code, err)
	}

	return nil
}

// Only definite refusals settle an intent. A timeout or gateway error can
// hide a change still in progress. Even a Docker 500 can follow a stop signal.
func requestError(action, id string, code int, err error) error {
	switch code {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusConflict, http.StatusPreconditionFailed, http.StatusTooManyRequests:
		return fmt.Errorf("%w: %s Docker container %s: %w", plan.ErrRefused, action, id, err)
	default:
		return fmt.Errorf("%s Docker container %s: %w", action, id, err)
	}
}

// AwaitSettled reports how an earlier request ended. Docker can finish a
// request after its client disconnected. It returns nil once the effect is
// visible, plan.ErrRefused once Docker shows that a start cannot take effect,
// and errUnsettled while the outcome is unknown.
func (rt *Runtime) AwaitSettled(ctx context.Context, id, step string, attempt journal.StartObservation) error {
	if step != journal.Stopping && step != journal.Starting {
		return fmt.Errorf("%w: unexpected step %q", errUnsettled, step)
	}

	state, err := rt.Inspect(ctx, id)
	if err != nil {
		return err
	}

	switch {
	case state.Self:
		return fmt.Errorf("%w: own container", errUnsettled)
	case step == journal.Starting:
		return startOutcome(state, attempt)
	case state.Status != string(container.StateExited):
		// A running container could still receive a delayed stop.
		return fmt.Errorf("%w: %s when %s", errUnsettled, state.Status, step)
	default:
		return nil
	}
}

// A service can exit before the first inspection. Without a failure reply,
// only a later start time proves that a stopped container ran.
func startOutcome(state plan.Snapshot, attempt journal.StartObservation) error {
	switch state.Status {
	case string(container.StateRunning):
		return nil
	case string(container.StateExited), string(container.StateCreated):
		// A stopped container confirms the failure Docker reported for
		// this request even if the previous attempt left the same error.
		if attempt.StartFailureReported {
			return fmt.Errorf("%w: Docker reported a failed start and the container is stopped", plan.ErrRefused)
		}
	default:
		return fmt.Errorf("%w: %s when starting", errUnsettled, state.Status)
	}

	baseline := plan.StartTime(attempt.StartBaseline)

	current := plan.StartTime(state.StartedAt)
	if baseline.IsZero() || current.IsZero() || current.Before(baseline) {
		return fmt.Errorf("%w: missing or unreliable start time", errUnsettled)
	}

	if current.After(baseline) {
		return nil
	}

	// State.Error survives across requests on the same container.
	// A stale error can coexist with a queued start. Treating it as a new
	// refusal could let that start run during the next backup.
	if attempt.StartErrorWasEmpty != nil && *attempt.StartErrorWasEmpty && state.HasStateError {
		return fmt.Errorf("%w: Docker recorded a new start error", plan.ErrRefused)
	}

	return fmt.Errorf("%w: %s when starting", errUnsettled, state.Status)
}

func (rt *Runtime) remaining(ctx context.Context, id string) (time.Duration, error) {
	if !fullID.MatchString(id) || (rt.self != "" && strings.HasPrefix(id, rt.self)) {
		return 0, plan.ErrIdentity
	}

	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("container change cancelled: %w", err)
	}

	deadline, ok := ctx.Deadline()
	if !ok {
		return 0, errDeadline
	}

	left := time.Until(deadline)
	if left <= 0 {
		return 0, fmt.Errorf("container change: %w", context.DeadlineExceeded)
	}

	return left, nil
}

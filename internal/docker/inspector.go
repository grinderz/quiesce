// Package docker resolves selectors and manages containers by their full IDs.
package docker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/plan"
)

const (
	readTimeout  = 10 * time.Second
	projectLabel = "com.docker.compose.project"
	serviceLabel = "com.docker.compose.service"
	oneOffLabel  = "com.docker.compose.oneoff"
)

var (
	ErrSelector = errors.New("expected exactly one container")
	errInvalid  = errors.New("invalid Docker response")
	fullID      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Inspector belongs to one sequential preview. Use a new one for each plan
// so stopped containers and replicas are discovered afresh.
type Inspector struct {
	engine    *client.Client
	inventory []container.Summary
	self      string
}

// New uses only the configured Unix socket. It makes no requests until Resolve.
func New(socket string) (*Inspector, error) {
	// Bound reads individually. A client-wide timeout would also interrupt
	// a graceful stop before its configured deadline.
	engine, err := client.New(client.WithHost("unix://"+socket), client.WithHTTPResponseHook(recordStatus))
	if err != nil {
		return nil, fmt.Errorf("configure Docker client: %w", err)
	}

	return &Inspector{engine: engine, self: selfID()}, nil
}

// Moby groups distinct HTTP codes under one error class. Keep the actual
// status per call, excluding the version probe that shares its context.
type statusKey struct{}

func withStatus(ctx context.Context) (context.Context, *int) {
	code := new(int)
	return context.WithValue(ctx, statusKey{}, code), code
}

func recordStatus(resp *http.Response) {
	req := resp.Request
	if req == nil || req.URL.Path == "/_ping" {
		return
	}

	if code, ok := req.Context().Value(statusKey{}).(*int); ok {
		*code = resp.StatusCode
	}
}

func (in *Inspector) Close() error {
	if err := in.engine.Close(); err != nil {
		return fmt.Errorf("close Docker client: %w", err)
	}

	return nil
}

// Resolve matches an inventory entry, then inspects its full ID and checks
// the selector again. Never follow a reused container name to a replacement.
func (in *Inspector) Resolve(ctx context.Context, selector config.Selector) (plan.Snapshot, error) {
	if in.inventory == nil {
		listCtx, cancel := context.WithTimeout(ctx, readTimeout)
		list, err := in.engine.ContainerList(listCtx, client.ContainerListOptions{All: true})

		cancel()

		if err != nil {
			return plan.Snapshot{}, fmt.Errorf("list Docker containers: %w", err)
		}

		in.inventory = list.Items
	}

	id, err := selectID(in.inventory, selector)
	if err != nil {
		return plan.Snapshot{}, err
	}

	return in.inspect(ctx, id, &selector)
}

func (in *Inspector) inspect(ctx context.Context, id string, selector *config.Selector) (plan.Snapshot, error) {
	if !fullID.MatchString(id) {
		return plan.Snapshot{}, plan.ErrIdentity
	}

	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	result, err := in.engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		// During initial resolution a failed inspection already rejects the plan.
		if selector == nil && cerrdefs.IsNotFound(err) && !client.IsErrConnectionFailed(err) {
			err = in.confirmMissing(ctx, id, err)
		}

		return plan.Snapshot{}, fmt.Errorf("inspect container %s: %w", id, err)
	}

	return snapshot(result.Container, id, selector, in.self)
}

// An inspect route can return 404 while the owner is still running. Require a
// fresh, complete inventory before treating that response as proof of removal.
func (in *Inspector) confirmMissing(ctx context.Context, id string, inspectErr error) error {
	ctx, code := withStatus(ctx)

	list, err := in.engine.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return fmt.Errorf("confirm removal: %w", errors.Join(inspectErr, err))
	}

	if *code != http.StatusOK || list.Items == nil {
		return fmt.Errorf("confirm removal: %w", errInvalid)
	}

	for _, item := range list.Items {
		if !fullID.MatchString(item.ID) {
			return fmt.Errorf("confirm removal: %w: incomplete container ID", errInvalid)
		}

		if item.ID == id {
			return fmt.Errorf("container is still listed: %w", inspectErr)
		}
	}

	return plan.ErrGone
}

func selectID(items []container.Summary, selector config.Selector) (string, error) {
	var (
		id    string
		count int
	)

	for _, item := range items {
		if matches(selector, item.Names, item.Labels) {
			id = item.ID
			count++
		}
	}

	if count != 1 {
		if compose := selector.Compose; compose != nil {
			return "", fmt.Errorf(
				"%w for Compose %s/%s, found %d",
				ErrSelector,
				compose.Project,
				compose.Service,
				count,
			)
		}

		return "", fmt.Errorf("%w named %q, found %d", ErrSelector, *selector.Container, count)
	}

	if !fullID.MatchString(id) {
		return "", fmt.Errorf("%w: expected a full container ID", errInvalid)
	}

	return id, nil
}

func matches(selector config.Selector, names []string, labels map[string]string) bool {
	if compose := selector.Compose; compose != nil {
		// A one-off 'docker compose run' job also carries the service labels.
		return labels[projectLabel] == compose.Project && labels[serviceLabel] == compose.Service &&
			!strings.EqualFold(labels[oneOffLabel], "true")
	}

	return slices.ContainsFunc(names, func(name string) bool {
		return strings.TrimPrefix(name, "/") == *selector.Container
	})
}

func snapshot(
	info container.InspectResponse, id string, selector *config.Selector, self string,
) (plan.Snapshot, error) {
	// Only a complete ID can identify a replacement during recovery.
	if !fullID.MatchString(info.ID) || info.Config == nil || info.State == nil || info.Name == "" {
		return plan.Snapshot{}, fmt.Errorf("%w: incomplete inspection for %s", errInvalid, id)
	}

	if info.ID != id || (selector != nil && !matches(*selector, []string{info.Name}, info.Config.Labels)) {
		return plan.Snapshot{}, fmt.Errorf("%w during inspection for %s", plan.ErrIdentity, id)
	}

	state := info.State
	if !consistent(state) {
		return plan.Snapshot{}, fmt.Errorf("%w: inconsistent %q state for %s", errInvalid, state.Status, info.Name)
	}

	result := plan.Snapshot{
		ID: id, Name: strings.TrimPrefix(info.Name, "/"), Status: string(state.Status),
		StartedAt: state.StartedAt, ExitCode: state.ExitCode, OOMKilled: state.OOMKilled,
		HasStateError:  state.Error != "",
		HasHealthcheck: enabled(info.Config.Healthcheck),
		AutoRemove:     info.HostConfig != nil && info.HostConfig.AutoRemove,
		Self:           self != "" && strings.HasPrefix(id, self),
	}
	if state.Health != nil && state.Health.Status != container.NoHealthcheck {
		result.Health = string(state.Health.Status)
	}

	return result, nil
}

func consistent(state *container.State) bool {
	switch state.Status {
	case container.StateRunning:
		return state.Running && !state.Paused && !state.Restarting && !state.Dead
	case container.StateCreated, container.StateExited:
		return !state.Running && !state.Paused && !state.Restarting && !state.Dead
	case container.StateDead:
		// Recovery may release a backup on a dead owner. Require the
		// independent flags to agree before trusting that status.
		return state.Dead && !state.Running && !state.Paused && !state.Restarting
	case container.StatePaused, container.StateRestarting, container.StateRemoving:
		// The planner reports these states as unsupported.
		return true
	default:
		return false
	}
}

func enabled(check *container.HealthConfig) bool {
	return check != nil && len(check.Test) >= 2 &&
		(check.Test[0] == "CMD" || check.Test[0] == "CMD-SHELL") && check.Test[1] != ""
}

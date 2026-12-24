// Package plan checks a configured backup plan against current service states.
package plan

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/graph"
)

// Snapshot records the resolved identity and state at inspection time.
type Snapshot struct {
	ID, Name, Status, Health        string
	StartedAt                       string
	ExitCode                        int
	HasHealthcheck, Self, OOMKilled bool
	AutoRemove                      bool
	// Docker can retain an earlier error across requests. Only its
	// presence matters for recovery. Keep private details out of the plan.
	HasStateError bool
}

// time.Parse also accepts single-digit hours, decimal commas and offsets
// like -24:00. Require Docker's RFC3339Nano syntax before comparing instants.
var startStamp = regexp.MustCompile(
	`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]([01]\d|2[0-3]):[0-5]\d)$`,
)

// StartTime returns the zero time when a missing or malformed timestamp
// cannot establish a new lifetime for a target or its backup owner.
func StartTime(value string) time.Time {
	if !startStamp.MatchString(value) {
		return time.Time{}
	}

	stamp, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}
	}

	return stamp
}

// Resolver must identify exactly one container per selector, including stopped ones.
type Resolver interface {
	Resolve(ctx context.Context, selector config.Selector) (Snapshot, error)
}

// Row holds one target in configuration order. Zero waves mean it is skipped.
type Row struct {
	Target, Ready       string
	Container           Snapshot
	StopWave, StartWave int
}

type Preview struct {
	Rows      []Row
	HookOwner *Snapshot
}

var (
	errUnknownPlan = errors.New("unknown plan")
	ErrUnsafe      = errors.New("unsafe plan")
	// ErrIdentity marks an identity mismatch detected by either the
	// adapter or the coordinator. An incomplete inspection is inconclusive.
	ErrIdentity = errors.New("container identity changed")
	// ErrGone reports that the runtime no longer knows a container ID.
	// A removed container cannot still be running any of its processes.
	ErrGone = errors.New("container no longer exists")
	// ErrRefused requires evidence that a request cannot take effect later.
	// A gateway error can arrive while Docker is still applying the change.
	ErrRefused = errors.New("runtime refused the request")
	// ErrStartFailureReported means the runtime answered this start with
	// an error. Inspect the container before treating it as a refusal.
	ErrStartFailureReported = errors.New("runtime reported a start failure")
)

const running = "running"

// Build inspects only the selected plan. The preview is valid for this observation only.
func Build(ctx context.Context, cfg *config.Config, name string, resolver Resolver) (Preview, error) {
	spec, ok := cfg.Plans[name]
	if !ok {
		return Preview{}, fmt.Errorf("%w %q", errUnknownPlan, name)
	}

	preview := Preview{Rows: make([]Row, 0, len(spec.Targets))}
	identities := make(map[string]string, len(spec.Targets))
	active := make(map[string][]string, len(spec.Targets))

	for _, id := range spec.Targets {
		target := cfg.Targets[id]

		container, err := resolver.Resolve(ctx, target.Docker)
		if err != nil {
			return Preview{}, fmt.Errorf("target %q: %w", id, err)
		}

		if err := container.checkTarget(target.Ready); err != nil {
			return Preview{}, fmt.Errorf("target %q: %w", id, err)
		}

		if prev, exists := identities[container.ID]; exists {
			return Preview{}, fmt.Errorf(
				"%w: targets %q and %q share container %q",
				ErrUnsafe,
				prev,
				id,
				container.Name,
			)
		}

		identities[container.ID] = id

		row := Row{Target: id, Ready: target.Ready, Container: container}
		if container.Status == running {
			active[id] = target.Requires
		} else {
			row.Ready = "skipped"
		}

		preview.Rows = append(preview.Rows, row)
	}

	if spec.HookOwner != nil {
		owner, err := resolver.Resolve(ctx, *spec.HookOwner)
		if err != nil {
			return Preview{}, fmt.Errorf("hook_owner: %w", err)
		}

		if err := owner.checkOwner(identities); err != nil {
			return Preview{}, err
		}

		preview.HookOwner = &owner
	}

	if err := schedule(preview.Rows, active); err != nil {
		return Preview{}, err
	}

	return preview, nil
}

func (container Snapshot) checkOwner(identities map[string]string) error {
	if id, exists := identities[container.ID]; exists {
		return fmt.Errorf("%w: hook_owner matches target %q", ErrUnsafe, id)
	}

	if container.ID == "" {
		return fmt.Errorf("%w: hook_owner missing container ID", ErrUnsafe)
	}

	if container.Self {
		return fmt.Errorf("%w: hook_owner cannot be Quiesce itself", ErrUnsafe)
	}

	if container.Status != running {
		return fmt.Errorf("%w: hook_owner must be running (status %q)", ErrUnsafe, container.Status)
	}

	return nil
}

func (container Snapshot) checkTarget(ready string) error {
	switch {
	case container.ID == "":
		return fmt.Errorf("%w: missing container ID", ErrUnsafe)
	case container.Self:
		return fmt.Errorf("%w: cannot stop Quiesce itself", ErrUnsafe)
	case container.Status == running && container.AutoRemove:
		return fmt.Errorf("%w: Docker would remove this container on stop (--rm)", ErrUnsafe)
	case container.Status != running && container.Status != "created" && container.Status != "exited":
		return fmt.Errorf("%w: unsupported container state %q", ErrUnsafe, container.Status)
	case ready == "healthy" && !container.HasHealthcheck:
		return fmt.Errorf("%w: ready=healthy requires a health check", ErrUnsafe)
	}

	return nil
}

// Recompute both directions because an inactive client can shorten the stop order.
func schedule(rows []Row, active map[string][]string) error {
	for _, row := range rows {
		for _, dep := range active[row.Target] {
			if _, ok := active[dep]; !ok {
				return fmt.Errorf("%w: running target %q requires stopped target %q", ErrUnsafe, row.Target, dep)
			}
		}
	}

	order, err := graph.Build(active)
	if err != nil {
		return fmt.Errorf("order running targets: %w", err)
	}

	stop := waveNumbers(order.Stop)
	start := waveNumbers(order.Start)

	for i, row := range rows {
		rows[i].StopWave = stop[row.Target]
		rows[i].StartWave = start[row.Target]
	}

	return nil
}

func waveNumbers(waves [][]string) map[string]int {
	numbers := make(map[string]int)

	for i, wave := range waves {
		for _, name := range wave {
			numbers[name] = i + 1
		}
	}

	return numbers
}

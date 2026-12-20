// Package journal persists one active backup and the data needed to resume it.
package journal

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/graph"
)

// Only BackingUp permits an external backup to be reading the data.
const (
	Preparing = "preparing"
	BackingUp = "backing_up"
	// BackupEnded releases the owner check. No inspection has started.
	BackupEnded = "backup_ended"
	// Verifying is saved before the first consistency inspection.
	// A worker that finds this phase must recheck and warn. An observed
	// change may have disappeared before its first durable write.
	Verifying = "verifying"
	Resuming  = "resuming"
)

// Stopping and Starting are durable intents written before the runtime call.
// Started records a completed start while readiness is still outstanding.
// Released marks a target an operator chose to leave in its current state.
const (
	Skipped  = "skipped"
	Pending  = "pending"
	Stopping = "stopping"
	Stopped  = "stopped"
	Starting = "starting"
	Started  = "started"
	Ready    = "ready"
	Released = "released"
)

const Version = 1

var errInvalid = errors.New("invalid journal")

type Run struct {
	Version    int       `json:"version"`
	RunID      string    `json:"run_id"`
	Plan       string    `json:"plan"`
	Phase      string    `json:"phase"`
	StartedAt  time.Time `json:"started_at"`
	Owner      *Owner    `json:"owner,omitempty"`
	TicketHash string    `json:"ticket_hash,omitempty"`
	// Attempts distinguishes successive Docker requests even if the same
	// target returns to the same step while an operator waits for the lock.
	Attempts uint64   `json:"attempts,omitempty"`
	Targets  []Target `json:"targets"`
	Error    string   `json:"error,omitempty"`
	// Warning survives retries and reports a backup that may be inconsistent.
	Warning string `json:"warning,omitempty"`
}

// Owner pins a hook to the original container lifetime.
type Owner struct {
	ContainerID string    `json:"container_id"`
	StartedAt   time.Time `json:"started_at"`
}

// Target freezes the policy and dependencies so a retry never consults a
// changed configuration or resolves a container name a second time.
type Target struct {
	StartObservation

	Name          string        `json:"name"`
	ContainerID   string        `json:"container_id"`
	ContainerName string        `json:"container_name,omitempty"`
	Before        string        `json:"before"`
	Step          string        `json:"step"`
	Requires      []string      `json:"requires"`
	Ready         string        `json:"ready"`
	ReadyTimeout  time.Duration `json:"ready_timeout"`
	StopTimeout   time.Duration `json:"stop_timeout"`
	ExitCodes     []int         `json:"exit_codes"`
	ExitCode      *int          `json:"exit_code,omitempty"`
	OOMKilled     bool          `json:"oom_killed,omitempty"`
	// ContainerStartedAt is the runtime's start time observed before the
	// first stop. Stopping keeps it, so any later value reveals a restart.
	ContainerStartedAt string `json:"container_started_at,omitempty"`
}

// StartObservation belongs to a single start intent. Keep the existing
// start_baseline key so a pending request can survive an upgrade. Only a
// recorded clean state can establish that a later error is new. Keep false
// explicit so older readers reject a pending retry with a pre-existing
// error. A nil flag indicates that no observation was recorded.
type StartObservation struct {
	StartBaseline      string `json:"start_baseline,omitempty"`
	StartErrorWasEmpty *bool  `json:"start_error_was_empty,omitempty"`
	// Only the reply to this attempt can set this flag. An error seen
	// during inspection could belong to an earlier attempt.
	StartFailureReported bool `json:"start_failure_reported,omitempty"`
}

func (run *Run) Pending() []string {
	names := make([]string, 0, len(run.Targets))
	for _, target := range run.Targets {
		if target.Step != Skipped && target.Step != Ready && target.Step != Released {
			names = append(names, target.Name)
		}
	}

	return names
}

// ActionRef binds manual settlement to one phase and Docker attempt
// within a run. A later retry can leave the very same target starting.
func (run *Run) ActionRef() string {
	for _, target := range run.Targets {
		if target.Step == Starting || target.Step == Stopping {
			return fmt.Sprintf("%s:%d", run.Phase, run.Attempts)
		}
	}

	return ""
}

// Validate rejects incomplete records before they can authorize a restart.
func (run *Run) Validate() error {
	if run == nil || run.Version != Version {
		return fmt.Errorf("%w: unsupported version", errInvalid)
	}

	if run.RunID == "" || run.Plan == "" || run.StartedAt.IsZero() || len(run.Targets) == 0 {
		return fmt.Errorf("%w: incomplete run", errInvalid)
	}

	switch run.Phase {
	case Preparing, BackingUp, BackupEnded, Verifying, Resuming:
	default:
		return fmt.Errorf("%w: unknown phase %q", errInvalid, run.Phase)
	}

	ids := make(map[string]bool, len(run.Targets))

	all := make(map[string][]string, len(run.Targets))
	for _, target := range run.Targets {
		_, duplicate := all[target.Name]
		if target.Name == "" || target.ContainerID == "" || duplicate || ids[target.ContainerID] {
			return fmt.Errorf("%w: missing or repeated target identity %q", errInvalid, target.Name)
		}

		if err := target.validate(run.Phase); err != nil {
			return fmt.Errorf("target %q: %w", target.Name, err)
		}

		ids[target.ContainerID] = true
		all[target.Name] = target.Requires
	}

	if err := run.Owner.validate(ids); err != nil {
		return err
	}

	if _, err := graph.Build(all); err != nil {
		return fmt.Errorf("%w: %w", errInvalid, err)
	}

	_, err := run.Order()

	return err
}

// Order covers only targets that were running when the plan was prepared.
func (run *Run) Order() (graph.Order, error) {
	active := make(map[string][]string, len(run.Targets))
	for _, target := range run.Targets {
		if target.Before == "running" {
			active[target.Name] = target.Requires
		}
	}

	order, err := graph.Build(active)
	if err != nil {
		return graph.Order{}, fmt.Errorf("%w: active targets: %w", errInvalid, err)
	}

	return order, nil
}

func (owner *Owner) validate(ids map[string]bool) error {
	if owner != nil && (owner.ContainerID == "" || owner.StartedAt.IsZero() || ids[owner.ContainerID]) {
		return fmt.Errorf("%w: invalid hook owner", errInvalid)
	}

	return nil
}

func (target Target) validate(phase string) error {
	if !target.validStep(phase) {
		return fmt.Errorf("inconsistent step %q for %q in phase %q: %w", target.Step, target.Before, phase, errInvalid)
	}

	policy := config.Policy{
		StopTimeout: target.StopTimeout, ReadyTimeout: target.ReadyTimeout,
		Ready: target.Ready, ExitCodes: target.ExitCodes,
	}

	return policy.ValidateRecorded()
}

func (target Target) validStep(phase string) bool {
	if target.Before == "exited" || target.Before == "created" {
		return target.Step == Skipped
	}

	if target.Before != "running" {
		return false
	}

	switch target.Step {
	case Pending, Stopping:
		return phase == Preparing || phase == Resuming
	case Stopped:
		if phase == Preparing || phase == Resuming {
			return true
		}

		return target.ExitCode != nil && !target.OOMKilled && slices.Contains(target.ExitCodes, *target.ExitCode)
	case Released:
		return phase == BackupEnded || phase == Verifying || phase == Resuming
	case Starting, Started, Ready:
		return phase == Resuming
	default:
		return false
	}
}

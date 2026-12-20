package config

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/grinderz/quiesce/internal/graph"
)

var (
	errInvalid = errors.New("invalid configuration")
	identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
	// Compose normalizes project names to this form, so others never match.
	projectName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errInvalid, fmt.Sprintf(format, args...))
}

// Validate checks a configured restart policy.
func (policy Policy) Validate() error {
	// Docker stop timeouts use whole seconds.
	const minTimeout = time.Second

	switch {
	case policy.StopTimeout < minTimeout:
		return invalid("stop_timeout must be at least 1s")
	case policy.ReadyTimeout < minTimeout:
		return invalid("ready_timeout must be at least 1s")
	}

	return policy.ValidateRecorded()
}

// ValidateRecorded checks a journaled policy. Earlier versions accepted any
// positive timeout, and an interrupted run must stay recoverable after an upgrade.
func (policy Policy) ValidateRecorded() error {
	const (
		killed      = 137
		maxExitCode = 255
	)

	switch {
	case policy.StopTimeout <= 0:
		return invalid("stop_timeout must be positive")
	case policy.ReadyTimeout <= 0:
		return invalid("ready_timeout must be positive")
	case policy.Ready != "running" && policy.Ready != "healthy":
		return invalid("ready must be running or healthy")
	case len(policy.ExitCodes) == 0:
		return invalid("exit_codes must not be empty")
	}

	var seen [maxExitCode + 1]bool
	for _, code := range policy.ExitCodes {
		if code < 0 || code > maxExitCode || code == killed {
			return invalid("exit_codes contains %d, expected 0..255 except 137", code)
		}

		if seen[code] {
			return invalid("exit_codes contains duplicate %d", code)
		}

		seen[code] = true
	}

	return nil
}

func (sel Selector) validate() error {
	hasContainer := sel.Container != nil
	hasCompose := sel.Compose != nil

	if hasContainer == hasCompose {
		return invalid("specify exactly one of docker.container or docker.compose")
	}

	if sel.Compose != nil {
		if !projectName.MatchString(sel.Compose.Project) || !identifier.MatchString(sel.Compose.Service) {
			return invalid("docker.compose needs a lowercase project name and a valid service name")
		}
	} else if !identifier.MatchString(*sel.Container) {
		return invalid("invalid docker.container name %q", *sel.Container)
	}

	return nil
}

// key identifies equal selectors offline. Different selectors may still
// resolve to the same container ID, which needs a live Docker inspection.
func (sel Selector) key() string {
	if sel.Compose != nil {
		return sel.Compose.Project + "/" + sel.Compose.Service
	}

	return *sel.Container
}

func (target Target) validate(name string) error {
	if !identifier.MatchString(name) {
		return invalid("invalid target name %q", name)
	}

	if err := target.Docker.validate(); err != nil {
		return err
	}

	return target.Validate()
}

// ValidatePlanName checks the syntax shared by YAML plans and hook commands.
func ValidatePlanName(name string) error {
	// The name travels in the request line. Leave room for headers in
	// the daemon's 8 KiB budget so it can explicitly reject a begin.
	const maxPlanNameBytes = 4 << 10

	if len(name) > maxPlanNameBytes {
		return invalid("invalid plan name: exceeds %d bytes", maxPlanNameBytes)
	}

	if !identifier.MatchString(name) {
		return invalid("invalid plan name %q", name)
	}

	return nil
}

func (spec planSpec) compile(name string, targets map[string]Target) (Plan, error) {
	if err := ValidatePlanName(name); err != nil {
		return Plan{}, err
	}

	if len(spec.Targets) == 0 {
		return Plan{}, invalid("targets must not be empty")
	}

	plan := Plan{Targets: spec.Targets}
	if spec.HookOwner != nil {
		if err := spec.HookOwner.Docker.validate(); err != nil {
			return Plan{}, fmt.Errorf("hook_owner: %w", err)
		}

		plan.HookOwner = &spec.HookOwner.Docker
	}

	requires, err := spec.dependencies(targets)
	if err != nil {
		return Plan{}, err
	}

	order, err := graph.Build(requires)
	if err != nil {
		return Plan{}, fmt.Errorf("order targets: %w", err)
	}

	plan.Order = order

	return plan, nil
}

func (spec planSpec) dependencies(targets map[string]Target) (map[string][]string, error) {
	requires := make(map[string][]string, len(spec.Targets))

	selectors := make(map[string]string, len(spec.Targets))
	for _, id := range spec.Targets {
		target, ok := targets[id]
		if !ok {
			return nil, invalid("unknown target %q", id)
		}

		if _, exists := requires[id]; exists {
			return nil, invalid("duplicate target %q", id)
		}

		key := target.Docker.key()
		if spec.HookOwner != nil && key == spec.HookOwner.Docker.key() {
			return nil, invalid("hook_owner matches target %q", id)
		}

		if prev, exists := selectors[key]; exists {
			return nil, invalid("targets %q and %q have the same selector", prev, id)
		}

		selectors[key] = id
		requires[id] = target.Requires
	}

	for _, id := range spec.Targets {
		for _, dep := range requires[id] {
			if _, ok := requires[dep]; !ok {
				return nil, invalid("target %q requires %q outside this plan", id, dep)
			}
		}
	}

	return requires, nil
}

// Package control serves read-only queries and optional backup hooks over
// a private Unix socket. Public responses omit individual container IDs.
package control

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/docker"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

const (
	statusPath     = "/v1/status"
	planPrefix     = "/v1/plans/"
	requestTimeout = time.Minute
)

type APIError struct {
	Error string `json:"error"`
}

type Status struct {
	RunID     string   `json:"run_id,omitempty"`
	Plan      string   `json:"plan,omitempty"`
	Phase     string   `json:"phase"`
	Elapsed   string   `json:"elapsed,omitempty"`
	Pending   []string `json:"pending,omitzero"`
	ActionRef string   `json:"action_ref,omitempty"`
	Error     string   `json:"error,omitempty"`
	Warning   string   `json:"warning,omitempty"`
}

type Preview struct {
	Rows      []Row  `json:"rows"`
	HookOwner *Owner `json:"hook_owner,omitempty"`
}

type Row struct {
	Target    string `json:"target"`
	Container string `json:"container"`
	State     string `json:"state"`
	Health    string `json:"health,omitempty"`
	StopWave  int    `json:"stop_wave"`
	StartWave int    `json:"start_wave"`
	Ready     string `json:"ready"`
}

type Owner struct {
	Name  string `json:"name"`
	State string `json:"state"`
}

func ReadStatus(dir string) (Status, error) {
	run, err := journal.Read(dir)
	if errors.Is(err, journal.ErrIdle) {
		return Status{Phase: "idle"}, nil
	}

	if err != nil {
		return Status{}, fmt.Errorf("read status from %q: %w", dir, err)
	}

	elapsed := max(0, time.Since(run.StartedAt).Truncate(time.Second))

	return Status{
		RunID: run.RunID, Plan: run.Plan, Phase: run.Phase, Elapsed: elapsed.String(),
		Pending: run.Pending(), ActionRef: journal.ConfirmableAction(dir, run), Error: run.Error, Warning: run.Warning(),
	}, nil
}

// InspectPlan uses a fresh inspector for each preview. Nothing is cached
// between requests, including the list of running and stopped containers.
func InspectPlan(ctx context.Context, cfg *config.Config, name string) (Preview, error) {
	inspector, err := docker.New(cfg.DockerSocket)
	if err != nil {
		return Preview{}, err
	}

	result, err := plan.Build(ctx, cfg, name, inspector)
	closeErr := inspector.Close()

	if err != nil {
		return Preview{}, fmt.Errorf("plan %q: %w", name, err)
	}

	if closeErr != nil {
		return Preview{}, closeErr
	}

	preview := Preview{Rows: make([]Row, 0, len(result.Rows))}
	for _, row := range result.Rows {
		snapshot := row.Container
		preview.Rows = append(preview.Rows, Row{
			Target: row.Target, Container: snapshot.Name, State: snapshot.Status, Health: snapshot.Health,
			StopWave: row.StopWave, StartWave: row.StartWave, Ready: row.Ready,
		})
	}

	if owner := result.HookOwner; owner != nil {
		preview.HookOwner = &Owner{Name: owner.Name, State: owner.Status}
	}

	return preview, nil
}

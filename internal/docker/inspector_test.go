package docker

import (
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/plan"
)

func TestSelectID(t *testing.T) {
	t.Parallel()

	name := "db"
	exact := config.Selector{Container: &name}
	compose := config.Selector{Compose: &config.Compose{Project: "reader", Service: "db"}}
	id := strings.Repeat("a", 64)

	database := container.Summary{
		Names: []string{"/db"}, ID: id,
		Labels: map[string]string{projectLabel: "reader", serviceLabel: "db"}, State: container.StateExited,
	}
	other := container.Summary{
		Names: []string{"/db-backup", "/proxy/db"}, ID: strings.Repeat("b", 64),
		Labels: map[string]string{projectLabel: "another", serviceLabel: "db"},
	}
	job := container.Summary{
		Names: []string{"/reader-db-run"}, ID: strings.Repeat("c", 64),
		Labels: map[string]string{projectLabel: "reader", serviceLabel: "db", oneOffLabel: "True"},
	}
	replica := container.Summary{
		Names: []string{"/reader-db-2"}, ID: strings.Repeat("d", 64),
		Labels: database.Labels, State: container.StateRunning,
	}

	for _, tc := range []struct {
		name     string
		selector config.Selector
		list     []container.Summary
		wantErr  string
	}{
		{"exact name", exact, []container.Summary{other, database, replica}, ""},
		{"substring and link alias", exact, []container.Summary{other}, "found 0"},
		{"project and service", compose, []container.Summary{other, job, database}, ""},
		{"only one-off", compose, []container.Summary{job}, "found 0"},
		{"running and exited replicas", compose, []container.Summary{database, replica}, "found 2"},
		{"bad ID", exact, []container.Summary{{ID: "short", Names: database.Names}}, "full container ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := selectID(tc.list, tc.selector)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || got != "" {
					t.Errorf("selectID() = %q, %v, want error containing %q", got, err, tc.wantErr)
				}

				return
			}

			if err != nil || got != id {
				t.Errorf("selectID() = %q, %v, want %q", got, err, id)
			}
		})
	}
}

func TestSnapshot(t *testing.T) {
	t.Parallel()

	name := "db"
	selector := config.Selector{Container: &name}
	id := strings.Repeat("a", 64)
	info := container.InspectResponse{
		ID: id, Name: "/db",
		State: &container.State{
			Status: container.StateRunning, Running: true,
			Health: &container.Health{Status: container.Starting},
		},
		Config: &container.Config{Healthcheck: &container.HealthConfig{Test: []string{"CMD-SHELL", "pg_isready"}}},
	}

	got, err := snapshot(info, id, &selector, id[:12])
	if err != nil {
		t.Fatal(err)
	}

	want := plan.Snapshot{ID: id, Name: "db", Status: "running", Health: "starting", HasHealthcheck: true, Self: true}
	if got != want {
		t.Errorf("snapshot() = %#v, want %#v", got, want)
	}

	info.Config.Healthcheck.Test = []string{"NONE"}
	info.State.Health = nil
	info.HostConfig = &container.HostConfig{AutoRemove: true}

	got, err = snapshot(info, id, &selector, "")
	if err != nil || got.HasHealthcheck || got.Self || got.Health != "" || !got.AutoRemove {
		t.Errorf("auto-remove with disabled health check: %#v, %v", got, err)
	}
}

func TestDeadOwnerFlags(t *testing.T) {
	t.Parallel()

	info := container.InspectResponse{
		ID: strings.Repeat("a", 64), Name: "/backup", Config: &container.Config{},
		State: &container.State{Status: container.StateDead, Dead: true},
	}
	if got, err := snapshot(info, info.ID, nil, ""); err != nil || got.Status != "dead" {
		t.Fatalf("dead owner: %+v, %v", got, err)
	}

	for _, state := range []container.State{
		{Status: container.StateDead},
		{Status: container.StateDead, Running: true},
		{Status: container.StateDead, Dead: true, Running: true},
		{Status: container.StateDead, Dead: true, Paused: true},
		{Status: container.StateDead, Dead: true, Restarting: true},
	} {
		info.State = &state
		if _, err := snapshot(info, info.ID, nil, ""); !errors.Is(err, errInvalid) {
			t.Errorf("accepted conflicting owner flags: %+v", state)
		}
	}
}

func TestSnapshotRejectsChangedOrIncompleteInspection(t *testing.T) {
	t.Parallel()

	name := "db"
	selector := config.Selector{Container: &name}
	id := strings.Repeat("a", 64)

	for _, tc := range []struct {
		name   string
		modify func(*container.InspectResponse)
		want   error
	}{
		{"replaced", func(info *container.InspectResponse) { info.ID = strings.Repeat("b", 64) }, plan.ErrIdentity},
		{"renamed", func(info *container.InspectResponse) { info.Name = "/other" }, plan.ErrIdentity},
		{"missing ID", func(info *container.InspectResponse) { info.ID = "" }, errInvalid},
		{"short ID", func(info *container.InspectResponse) { info.ID = id[:12] }, errInvalid},
		{"malformed ID", func(info *container.InspectResponse) { info.ID = strings.Repeat("g", 64) }, errInvalid},
		{"missing config", func(info *container.InspectResponse) { info.Config = nil }, errInvalid},
		{"missing state", func(info *container.InspectResponse) { info.State = nil }, errInvalid},
		{"conflicting flags", func(info *container.InspectResponse) { info.State.Paused = true }, errInvalid},
		{"unknown state", func(info *container.InspectResponse) { info.State.Status = "unknown" }, errInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			info := container.InspectResponse{
				ID: id, Name: "/db", Config: &container.Config{},
				State: &container.State{Status: container.StateRunning, Running: true},
			}
			tc.modify(&info)

			if _, err := snapshot(info, id, &selector, ""); !errors.Is(err, tc.want) {
				t.Errorf("snapshot() error = %v, want %v", err, tc.want)
			}
		})
	}
}

package plan_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/plan"
)

type inventory map[string]plan.Snapshot

var errMissing = errors.New("no such container")

func (containers inventory) Resolve(_ context.Context, selector config.Selector) (plan.Snapshot, error) {
	var key string
	if selector.Compose != nil {
		key = selector.Compose.Project + "/" + selector.Compose.Service
	} else {
		key = *selector.Container
	}

	container, ok := containers[key]
	if !ok {
		return plan.Snapshot{}, errMissing
	}

	return container, nil
}

func fixture(t *testing.T) (*config.Config, inventory) {
	t.Helper()

	const input = `version: 1
targets:
  db: {docker: {compose: {project: reader, service: db}}, ready: healthy}
  app: {docker: {container: reader}, requires: [db]}
  proxy: {docker: {container: frontend}, requires: [app]}
  video: {docker: {container: video}}
plans:
  backup:
    targets: [app, db, proxy]
    hook_owner: {docker: {container: backrest}}
  database: {targets: [db]}
  other: {targets: [video]}
`

	cfg, err := config.Decode(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}

	return cfg, inventory{
		"reader/db": {ID: "a", Name: "reader-db-1", Status: "running", Health: "unhealthy", HasHealthcheck: true},
		"reader":    {ID: "b", Name: "reader", Status: "running"},
		"frontend":  {ID: "c", Name: "frontend", Status: "exited"},
		"backrest":  {ID: "d", Name: "backrest", Status: "running"},
	}
}

func TestBuild(t *testing.T) {
	t.Parallel()
	cfg, containers := fixture(t)

	got, err := plan.Build(t.Context(), cfg, "backup", containers)
	if err != nil {
		t.Fatal(err)
	}

	// Skipping the frontend promotes its dependency and the database by one stop wave.
	owner := containers["backrest"]

	want := plan.Preview{
		Rows: []plan.Row{
			{Target: "app", Container: containers["reader"], Ready: "running", StopWave: 1, StartWave: 2},
			{Target: "db", Container: containers["reader/db"], Ready: "healthy", StopWave: 2, StartWave: 1},
			{Target: "proxy", Container: containers["frontend"], Ready: "skipped"},
		},
		HookOwner: &owner,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Build() = %#v, want %#v", got, want)
	}
}

func TestBuildAllStopped(t *testing.T) {
	t.Parallel()
	cfg, containers := fixture(t)
	containers["reader/db"] = plan.Snapshot{ID: "a", Status: "created", HasHealthcheck: true}
	containers["reader"] = plan.Snapshot{ID: "b", Status: "exited"}

	got, err := plan.Build(t.Context(), cfg, "backup", containers)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Rows) != 3 {
		t.Fatalf("want 3 skipped rows, got %#v", got.Rows)
	}

	for _, row := range got.Rows {
		if row.Ready != "skipped" || row.StartWave != 0 || row.StopWave != 0 {
			t.Errorf("expected an inactive target, got %#v", row)
		}
	}
}

func TestAutoRemove(t *testing.T) {
	t.Parallel()

	cfg, containers := fixture(t)
	for _, name := range []string{"backrest", "frontend"} {
		item := containers[name]
		item.AutoRemove = true
		containers[name] = item
	}

	// Quiesce never stops the owner or a target that was already down.
	if _, err := plan.Build(t.Context(), cfg, "backup", containers); err != nil {
		t.Fatal(err)
	}

	db := containers["reader/db"]
	db.AutoRemove = true
	containers["reader/db"] = db

	if _, err := plan.Build(t.Context(), cfg, "backup", containers); !errors.Is(err, plan.ErrUnsafe) {
		t.Fatalf("auto-remove database: %v", err)
	}
}

func TestBuildOnlySelected(t *testing.T) {
	t.Parallel()
	cfg, containers := fixture(t)

	_, err := plan.Build(t.Context(), cfg, "unknown", nil)
	if err == nil || !strings.Contains(err.Error(), "unknown plan") {
		t.Errorf("unexpected error %v", err)
	}

	got, err := plan.Build(t.Context(), cfg, "database", inventory{"reader/db": containers["reader/db"]})
	if err != nil {
		t.Fatal(err)
	}

	if got.HookOwner != nil || len(got.Rows) != 1 || got.Rows[0].Target != "db" {
		t.Errorf("unexpected plan %#v", got)
	}
}

func TestBuildInvalid(t *testing.T) {
	t.Parallel()

	type snapshot = plan.Snapshot

	for _, tc := range []struct {
		name, key string
		container snapshot
		want      string
	}{
		{"missing id", "reader", snapshot{Status: "running"}, "missing container ID"},
		{"same id", "reader", snapshot{ID: "a", Status: "running"}, "share container"},
		{"self", "reader", snapshot{ID: "b", Status: "running", Self: true}, "Quiesce itself"},
		{"paused", "reader", snapshot{ID: "b", Status: "paused"}, "paused"},
		{"restarting", "reader", snapshot{ID: "b", Status: "restarting"}, "restarting"},
		{"dead", "reader", snapshot{ID: "b", Status: "dead"}, "dead"},
		{"removing", "reader", snapshot{ID: "b", Status: "removing"}, "removing"},
		{"unknown state", "reader", snapshot{ID: "b"}, "unsupported"},
		{"no check", "reader/db", snapshot{ID: "a", Status: "running"}, "requires a health check"},
		{"stopped no check", "reader/db", snapshot{ID: "a", Status: "exited"}, "requires a health check"},
		{"stopped db", "reader/db", snapshot{ID: "a", Status: "exited", HasHealthcheck: true}, "requires stopped"},
		{"owner is target", "backrest", snapshot{ID: "a", Status: "running"}, "hook_owner matches"},
		{"owner missing id", "backrest", snapshot{Status: "running"}, "hook_owner missing container ID"},
		{"owner is self", "backrest", snapshot{ID: "d", Status: "running", Self: true}, "hook_owner cannot be Quiesce"},
		{"owner stopped", "backrest", snapshot{ID: "d", Status: "exited"}, "hook_owner must be running"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, containers := fixture(t)
			containers[tc.key] = tc.container

			got, err := plan.Build(t.Context(), cfg, "backup", containers)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %v, want %q", err, tc.want)
			}

			if got.Rows != nil || got.HookOwner != nil {
				t.Errorf("unexpected partial preview %#v", got)
			}
		})
	}
}

func TestBuildLookupError(t *testing.T) {
	t.Parallel()

	for key, want := range map[string]string{"reader": `target "app"`, "backrest": "hook_owner"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			cfg, containers := fixture(t)
			delete(containers, key)

			_, err := plan.Build(t.Context(), cfg, "backup", containers)
			if !errors.Is(err, errMissing) || !strings.Contains(err.Error(), want) {
				t.Errorf("error %v, want lookup failure for %s", err, want)
			}
		})
	}
}

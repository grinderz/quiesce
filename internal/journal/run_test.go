package journal

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grinderz/quiesce/internal/graph"
)

func frozenRun() *Run {
	started := time.Now().UTC()
	target := func(name, prefix string, deps ...string) Target {
		return Target{
			Name: name, ContainerID: strings.Repeat(prefix, 8), Requires: deps,
			Before: "running", Step: Pending, Ready: "running",
			ReadyTimeout: time.Minute, StopTimeout: time.Minute, ExitCodes: []int{0},
		}
	}

	job := target("dump", "1a5dd51b", "db")
	job.Before, job.Step = "exited", Skipped

	return &Run{
		Version: Version, RunID: "7UMZQ5KPVJV3VN2X4DIT2EFZWO", Plan: "weekly", StartedAt: started, Phase: Preparing,
		Owner:   &Owner{ContainerID: strings.Repeat("f1b3a19b", 8), StartedAt: started.Add(-time.Hour)},
		Targets: []Target{target("db", "b603e218"), target("app", "3729a05f", "db"), job},
	}
}

func TestStartObservationCompatibility(t *testing.T) {
	t.Parallel()

	const stamp = "2026-03-20T13:14:00Z"
	for _, tc := range []struct {
		data string
		want StartObservation
	}{
		{`{"step":"starting"}`, StartObservation{}},
		{`{"step":"starting","start_baseline":"2026-03-20T13:14:00Z"}`, StartObservation{StartBaseline: stamp}},
		{
			`{"step":"starting","start_baseline":"2026-03-20T13:14:00Z","start_error_was_empty":true}`,
			StartObservation{StartBaseline: stamp, StartErrorWasEmpty: new(true)},
		},
		{
			`{"step":"starting","start_baseline":"2026-03-20T13:14:00Z","start_error_was_empty":false}`,
			StartObservation{StartBaseline: stamp, StartErrorWasEmpty: new(false)},
		},
		{
			`{"step":"starting","start_error_was_empty":false,"start_failure_reported":true}`,
			StartObservation{StartErrorWasEmpty: new(false), StartFailureReported: true},
		},
	} {
		var target Target
		if err := json.Unmarshal([]byte(tc.data), &target); err != nil {
			t.Fatal(err)
		}

		if !reflect.DeepEqual(target.StartObservation, tc.want) {
			t.Errorf("observation from %s = %+v, want %+v", tc.data, target.StartObservation, tc.want)
		}

		encoded, err := json.Marshal(target)
		if err != nil {
			t.Fatal(err)
		}

		if strings.Contains(string(encoded), `"start_error_was_empty"`) != (tc.want.StartErrorWasEmpty != nil) {
			t.Errorf("error observation changed on write: %s", encoded)
		}

		if strings.Contains(string(encoded), `"start_failure_reported"`) != tc.want.StartFailureReported {
			t.Errorf("start response changed on write: %s", encoded)
		}
	}
}

func TestRunValidate(t *testing.T) {
	t.Parallel()

	run := frozenRun()
	if err := run.Validate(); err != nil {
		t.Fatal(err)
	}

	want := graph.Order{Start: [][]string{{"db"}, {"app"}}, Stop: [][]string{{"app"}, {"db"}}}
	if got, err := run.Order(); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Order() = %#v, %v, want %#v", got, err, want)
	}

	for _, tc := range []struct {
		name   string
		modify func(*Run)
	}{
		{"missing run ID", func(r *Run) { r.RunID = "" }},
		{"missing plan", func(r *Run) { r.Plan = "" }},
		{"missing start time", func(r *Run) { r.StartedAt = time.Time{} }},
		{"unknown phase", func(r *Run) { r.Phase = "idle" }},
		{"no targets", func(r *Run) { r.Targets = nil }},
		{"unnamed target", func(r *Run) { r.Targets[2].Name = "" }},
		{"missing container ID", func(r *Run) { r.Targets[0].ContainerID = "" }},
		{"duplicate target", func(r *Run) { r.Targets[2].Name = "app" }},
		{"duplicate ID", func(r *Run) { r.Targets[2].ContainerID = r.Targets[0].ContainerID }},
		{"missing owner ID", func(r *Run) { r.Owner.ContainerID = "" }},
		{"missing owner start time", func(r *Run) { r.Owner.StartedAt = time.Time{} }},
		{"owner is a target", func(r *Run) { r.Owner.ContainerID = r.Targets[1].ContainerID }},
		{"active depends on skipped", func(r *Run) { r.Targets[1].Requires = []string{"dump"} }},
		{"unknown dependency of skipped", func(r *Run) { r.Targets[2].Requires = []string{"missing"} }},
		{"cycle", func(r *Run) { r.Targets[0].Requires = []string{"app"} }},
		{"invalid policy", func(r *Run) { r.Targets[0].ExitCodes = []int{137} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			record := frozenRun()
			tc.modify(record)

			if err := record.Validate(); err == nil {
				t.Fatal("accepted inconsistent journal")
			}
		})
	}
}

func TestRunValidateSteps(t *testing.T) {
	t.Parallel()

	for phase, runningSteps := range map[string][]string{
		Preparing:   {Pending, Stopping, Stopped},
		BackingUp:   {Stopped},
		BackupEnded: {Stopped, Released},
		Verifying:   {Stopped, Released},
		Resuming:    {Pending, Stopping, Stopped, Starting, Started, Ready, Released},
	} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()

			run := frozenRun()
			run.Phase = phase
			run.Targets = run.Targets[:1]

			target := &run.Targets[0]
			for before, allowed := range map[string][]string{
				"running": runningSteps, "created": {Skipped}, "exited": {Skipped}, "paused": nil,
			} {
				target.Before = before
				steps := []string{Pending, Stopping, Stopped, Starting, Started, Ready, Released, Skipped, "", "unknown"}

				for _, step := range steps {
					target.Step = step
					target.ExitCode = nil

					if step == Stopped {
						target.ExitCode = new(int)
					}

					if err := run.Validate(); (err == nil) != slices.Contains(allowed, step) {
						t.Errorf("before=%q step=%q: %v, valid steps %v", before, step, err, allowed)
					}
				}
			}
		})
	}
}

// A failed stop must remain journalable for rollback, but cannot authorize a backup.
func TestRunValidateExit(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name              string
		code              *int
		killed, canBackUp bool
	}{
		{"missing status", nil, false, false},
		{"unexpected code", new(1), false, false},
		{"forcibly killed", new(137), false, false},
		{"OOM with allowed code", new(0), true, false},
		{"accepted signal", new(143), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			run := frozenRun()
			run.Targets = run.Targets[:1]
			target := &run.Targets[0]
			target.Step, target.ExitCodes = Stopped, []int{0, 143}
			target.ExitCode, target.OOMKilled = tc.code, tc.killed

			for _, phase := range []string{Preparing, BackingUp, BackupEnded, Verifying, Resuming} {
				run.Phase = phase
				wantValid := phase == Preparing || phase == Resuming || tc.canBackUp

				if err := run.Validate(); (err == nil) != wantValid {
					t.Errorf("phase=%q: %v, want valid=%t", phase, err, wantValid)
				}
			}
		})
	}
}

// Earlier versions accepted any positive timeout. Their runs stay recoverable.
func TestRecordedSubsecondPolicy(t *testing.T) {
	t.Parallel()

	run := frozenRun()
	run.Targets[0].ReadyTimeout = 500 * time.Millisecond
	run.Targets[0].StopTimeout = time.Millisecond

	if err := run.Validate(); err != nil {
		t.Fatal(err)
	}

	run.Targets[0].StopTimeout = 0
	if err := run.Validate(); err == nil {
		t.Fatal("zero timeout accepted")
	}
}

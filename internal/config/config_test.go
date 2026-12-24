package config_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/graph"
)

func TestDecodeExample(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("../../examples/quiesce.yaml")
	if err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	plan := cfg.Plans["appdata"]

	want := graph.Order{
		Start: [][]string{{"db", "downloads"}, {"dump", "reader"}},
		Stop:  [][]string{{"downloads", "dump", "reader"}, {"db"}},
	}
	if !reflect.DeepEqual(plan.Order, want) {
		t.Errorf("appdata order = %#v, want %#v", plan.Order, want)
	}

	if plan.HookOwner == nil || plan.HookOwner.Container == nil || *plan.HookOwner.Container != "backup-agent" {
		t.Errorf("hook owner = %#v, want backup-agent", plan.HookOwner)
	}

	reader := cfg.Targets["reader"]
	if reader.Docker.Compose == nil || *reader.Docker.Compose != (config.Compose{Project: "reader", Service: "app"}) {
		t.Errorf("reader selector = %#v", reader.Docker.Compose)
	}

	if reader.Ready != "healthy" || !reflect.DeepEqual(reader.ExitCodes, []int{0, 143}) {
		t.Errorf("reader policy = %#v", reader.Policy)
	}

	if cfg.Targets["downloads"].StopTimeout != 3*time.Minute || cfg.Targets["dump"].Ready != "running" {
		t.Error("target overrides should only affect their own policies")
	}
}

const minimal = `version: 1
targets:
  db: {docker: {container: database}}
  app: {docker: {container: application}, requires: [db]}
plans:
  nightly: {targets: [db, app]}
`

func TestPlanNameLength(t *testing.T) {
	t.Parallel()

	const limit = 4096

	// Use an explicit YAML key to bypass the parser's simple-key limit.
	for _, size := range []int{limit, limit + 1} {
		name := strings.Repeat("a", size)
		input := strings.Replace(minimal, "nightly:", "? "+name+"\n  :", 1)

		_, err := config.Decode(strings.NewReader(input))
		if size == limit && err != nil {
			t.Fatalf("valid plan name rejected: %v", err)
		}

		if size > limit && (err == nil || !strings.Contains(err.Error(), "invalid plan name")) {
			t.Fatalf("oversized plan name returned %v", err)
		}
	}
}

func TestDecodeDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := config.Decode(strings.NewReader(minimal))
	if err != nil {
		t.Fatal(err)
	}

	if cfg.StateDir != "/var/lib/quiesce" || cfg.ControlSocket != "/run/quiesce/control.sock" ||
		cfg.DockerSocket != "/var/run/docker.sock" {
		t.Errorf("unexpected default paths: %s %s %s", cfg.StateDir, cfg.ControlSocket, cfg.DockerSocket)
	}

	want := config.Policy{
		StopTimeout: 2 * time.Minute, ReadyTimeout: 3 * time.Minute, Ready: "running", ExitCodes: []int{0},
	}
	if got := cfg.Targets["db"].Policy; !reflect.DeepEqual(got, want) {
		t.Fatalf("default policy = %#v, want %#v", got, want)
	}

	if cfg.Plans["nightly"].HookOwner != nil {
		t.Error("command-only plan unexpectedly has a hook owner")
	}

	cfg.Targets["db"].ExitCodes[0] = 143
	if !reflect.DeepEqual(cfg.Targets["app"].ExitCodes, []int{0}) {
		t.Error("targets must not share mutable exit code slices")
	}
}

func TestDecodeOverrides(t *testing.T) {
	t.Parallel()

	const input = `version: 1
state_dir: /data/state
control_socket: /run/control.sock
docker: {socket: /run/engine.sock}
defaults: {stop_timeout: 30s, ready_timeout: 45s, ready: healthy, exit_codes: [0, 143]}
targets:
  db: {docker: {container: db}}
  monitor: {docker: {container: monitor}, ready_timeout: 1m, ready: running, exit_codes: [0]}
plans:
  all: {targets: [db, monitor]}
  database: {targets: [db]}
`

	cfg, err := config.Decode(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}

	if cfg.StateDir != "/data/state" || cfg.ControlSocket != "/run/control.sock" ||
		cfg.DockerSocket != "/run/engine.sock" {
		t.Errorf("unexpected paths: %s %s %s", cfg.StateDir, cfg.ControlSocket, cfg.DockerSocket)
	}

	for name, want := range map[string]config.Policy{
		"db": {
			StopTimeout: 30 * time.Second, ReadyTimeout: 45 * time.Second,
			Ready: "healthy", ExitCodes: []int{0, 143},
		},
		"monitor": {
			StopTimeout: 30 * time.Second, ReadyTimeout: time.Minute,
			Ready: "running", ExitCodes: []int{0},
		},
	} {
		if got := cfg.Targets[name].Policy; !reflect.DeepEqual(got, want) {
			t.Errorf("%s policy = %#v, want %#v", name, got, want)
		}
	}

	if got := cfg.Plans["database"].Order.Start; !reflect.DeepEqual(got, [][]string{{"db"}}) {
		t.Errorf("unexpected targets in database plan: %v", got)
	}
}

func TestDecodeReadFailure(t *testing.T) {
	t.Parallel()

	if _, err := config.Decode(iotest.ErrReader(io.ErrUnexpectedEOF)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected a wrapped read failure, got %v", err)
	}
}

func TestSocketPaths(t *testing.T) {
	t.Parallel()

	const input = minimal + "control_socket: /srv/q/control.sock\n"
	for _, path := range []string{
		"/srv/q/control.sock", "/srv/q/control.sock/state",
		"/srv/q/control.sock.lock", "/srv/q/control.sock.lock/state",
		"/srv/q/control.sock/../state", "/srv/q/control.sock.lock/../state",
		"/srv/q/../q/control.sock.lock", "/var/run/docker.sock",
	} {
		if _, err := config.Decode(strings.NewReader(input + "state_dir: " + path)); err == nil {
			t.Errorf("accepted a socket or lock file as a directory: %s", path)
		}
	}

	for _, path := range []string{"/srv/q/state", "/srv/q/control.sock.d", "/srv/q/control.sock.locked"} {
		if _, err := config.Decode(strings.NewReader(input + "state_dir: " + path)); err != nil {
			t.Errorf("rejected a sibling directory: %s: %v", path, err)
		}
	}

	for _, path := range []string{"/srv/q/control.sock.lock", "/srv/q/control.sock/engine.sock", "/srv/q"} {
		if _, err := config.Decode(strings.NewReader(input + "docker: {socket: " + path + "}")); err == nil {
			t.Errorf("accepted conflicting Docker socket: %s", path)
		}
	}
}

func TestDecodeInvalid(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, from, to, want string
	}{
		{"empty", minimal, "# comment", "empty configuration"},
		{"malformed", minimal, "targets: [", "parse YAML"},
		{"extra document", minimal, minimal + "---\nversion: 1", "single YAML document"},
		{"duplicate key", minimal, minimal + "version: 1", "version"},
		{"unknown top-level key", minimal, minimal + "unknown_option: value", "unknown_option"},
		{"unknown key", "container: database", "contaner: database", "contaner"},
		{"null", "container: database", "container: null", "!!null"},
		{"wrong version", "version: 1", "version: 2", "version"},
		{"no targets", minimal, "version: 1", "targets"},
		{"relative state", minimal, minimal + "state_dir: here", "state_dir"},
		{"relative socket", minimal, minimal + "docker: {socket: relative}", "docker.socket"},
		{"socket collision", minimal, minimal + "control_socket: /var/run/./docker.sock", "must differ"},
		{"socket root", minimal, minimal + "control_socket: /", "clean file path"},
		{"socket alias", minimal, minimal + "control_socket: /srv/../control.sock", "clean file path"},
		{"bad defaults", minimal, minimal + "defaults: {ready: invalid}", "defaults"},
		{"invalid timeout", "requires: [db]", "stop_timeout: soon", "soon"},
		{"zero timeout", "requires: [db]", "stop_timeout: 0s", "stop_timeout"},
		{"negative timeout", "requires: [db]", "ready_timeout: -1s", "ready_timeout"},
		{"subsecond stop", "requires: [db]", "stop_timeout: 500ms", "at least 1s"},
		{"subsecond ready", "requires: [db]", "ready_timeout: 999ms", "at least 1s"},
		{"socket in state", minimal, minimal + "state_dir: /srv/q\ncontrol_socket: /srv/q/c.sock", "outside state_dir"},
		{"socket below state", minimal, minimal + "state_dir: /q\ncontrol_socket: /q/run/c.sock", "outside state_dir"},
		{"engine in state", minimal, minimal + "state_dir: /q\ndocker: {socket: /q/last-end-v2.json}", "outside state_dir"},
		{"uppercase project", "container: database", "compose: {project: Reader, service: db}", "lowercase project"},
		{"dotted project", "container: database", "compose: {project: a.b, service: db}", "lowercase project"},
		{"empty readiness", "requires: [db]", "ready: ''", "ready"},
		{"empty codes", "requires: [db]", "exit_codes: []", "exit_codes"},
		{"negative exit", "requires: [db]", "exit_codes: [-1]", "exit_codes"},
		{"large exit", "requires: [db]", "exit_codes: [256]", "exit_codes"},
		{"forced kill", "requires: [db]", "exit_codes: [137]", "137"},
		{"duplicate exit", "requires: [db]", "exit_codes: [0, 0]", "duplicate"},
		{"fractional exit", "requires: [db]", "exit_codes: [1.5]", "!!float"},
		{"target name", "app:", "bad/name:", "invalid target name"},
		{"empty container", "container: database", "container: ''", "docker.container"},
		{"empty plus compose", "container: database", "container: '', compose: {project: p, service: s}", "exactly one"},
		{"missing selector", "container: database", "", "exactly one"},
		{"container name", "container: database", "container: /db", "docker.container"},
		{"missing compose service", "container: database", "compose: {project: reader}", "docker.compose"},
		{"both selectors", "container: database", "container: db, compose: {project: p, service: s}", "exactly one"},
		{"duplicate selector", "application", "database", "same selector"},
		{"plan name", "nightly:", "bad/name:", "invalid plan name"},
		{"empty plan", "[db, app]", "[]", "targets must not be empty"},
		{"unknown target", "[db, app]", "[db, api]", "unknown target"},
		{"duplicate target", "[db, app]", "[db, db]", "duplicate target"},
		{"missing dependency", "[db, app]", "[app]", "outside this plan"},
		{"invalid owner", "[db, app]", "[db, app], hook_owner: {}", "hook_owner"},
		{"owner is target", "[db, app]", "[db, app], hook_owner: {docker: {container: database}}", "matches target"},
		{"unknown dependency", "requires: [db]", "requires: [other]", "unknown target"},
		{"cycle", "docker: {container: database}", "docker: {container: database}, requires: [app]", "app -> db -> app"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			input := strings.Replace(minimal, tc.from, tc.to, 1)

			cfg, err := config.Decode(strings.NewReader(input))
			if cfg != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Decode() = (%v, %v), want nil and error containing %q", cfg, err, tc.want)
			}
		})
	}
}

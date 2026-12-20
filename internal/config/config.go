// Package config loads Quiesce plans without contacting a container runtime.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/grinderz/quiesce/internal/graph"
)

const DefaultControlSocket = "/run/quiesce/control.sock"

// Config contains effective settings and an order for each validated plan.
type Config struct {
	StateDir      string
	ControlSocket string
	DockerSocket  string
	Targets       map[string]Target
	Plans         map[string]Plan
}

type Target struct {
	Policy

	Docker   Selector
	Requires []string
}

type Plan struct {
	Targets   []string
	HookOwner *Selector
	Order     graph.Order
}

type Policy struct {
	StopTimeout  time.Duration `yaml:"stop_timeout"`
	ReadyTimeout time.Duration `yaml:"ready_timeout"`
	Ready        string        `yaml:"ready"`
	ExitCodes    []int         `yaml:"exit_codes"`
}

// Selector requires exactly one field, even when a name is explicitly empty.
type Selector struct {
	Container *string  `yaml:"container"`
	Compose   *Compose `yaml:"compose"`
}

type Compose struct {
	Project string `yaml:"project"`
	Service string `yaml:"service"`
}

type document struct {
	Version       int    `yaml:"version"`
	StateDir      string `yaml:"state_dir"`
	ControlSocket string `yaml:"control_socket"`
	Docker        struct {
		Socket string `yaml:"socket"`
	} `yaml:"docker"`
	Defaults Policy                `yaml:"defaults"`
	Targets  map[string]targetSpec `yaml:"targets"`
	Plans    map[string]planSpec   `yaml:"plans"`
}

// Pointer fields distinguish omitted overrides from invalid zero values.
type targetSpec struct {
	Docker       Selector       `yaml:"docker"`
	Requires     []string       `yaml:"requires"`
	StopTimeout  *time.Duration `yaml:"stop_timeout"`
	ReadyTimeout *time.Duration `yaml:"ready_timeout"`
	Ready        *string        `yaml:"ready"`
	ExitCodes    []int          `yaml:"exit_codes"`
}

type planSpec struct {
	Targets   []string `yaml:"targets"`
	HookOwner *struct {
		Docker Selector `yaml:"docker"`
	} `yaml:"hook_owner"`
}

func (spec targetSpec) resolve(policy Policy) Target {
	if spec.StopTimeout != nil {
		policy.StopTimeout = *spec.StopTimeout
	}

	if spec.ReadyTimeout != nil {
		policy.ReadyTimeout = *spec.ReadyTimeout
	}

	if spec.Ready != nil {
		policy.Ready = *spec.Ready
	}

	if spec.ExitCodes != nil {
		policy.ExitCodes = spec.ExitCodes
	} else {
		policy.ExitCodes = slices.Clone(policy.ExitCodes)
	}

	return Target{Docker: spec.Docker, Requires: spec.Requires, Policy: policy}
}

func defaults() document {
	const (
		stop  = 2 * time.Minute
		ready = 3 * time.Minute
	)

	doc := document{
		StateDir:      "/var/lib/quiesce",
		ControlSocket: DefaultControlSocket,
		Defaults:      Policy{StopTimeout: stop, ReadyTimeout: ready, Ready: "running", ExitCodes: []int{0}},
	}
	doc.Docker.Socket = "/var/run/docker.sock"

	return doc
}

// Decode accepts exactly one versioned YAML document.
func Decode(r io.Reader) (*Config, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}

	if err := checkDocument(data); err != nil {
		return nil, err
	}

	doc := defaults()
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode YAML: %w", err)
	}

	return doc.compile()
}

// Check the YAML nodes before decoding into Go values. Otherwise a null can
// silently select a default and a fractional exit code can become an integer.
func checkDocument(data []byte) error {
	decoder := yaml.NewDecoder(bytes.NewReader(data))

	var root yaml.Node
	if err := decoder.Decode(&root); err != nil {
		if errors.Is(err, io.EOF) {
			return invalid("empty configuration")
		}

		return fmt.Errorf("parse YAML: %w", err)
	}

	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return invalid("expected a single YAML document")
	}

	return checkNodes(&root)
}

func checkNodes(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.Tag != "!!str" && node.Tag != "!!int" && node.Tag != "!!merge" {
		return invalid("line %d: unexpected %s value %q", node.Line, node.Tag, node.Value)
	}

	for _, child := range node.Content {
		if err := checkNodes(child); err != nil {
			return err
		}
	}

	return nil
}

func (doc *document) validatePaths() error {
	paths := map[string]string{
		"state_dir":      doc.StateDir,
		"control_socket": doc.ControlSocket,
		"docker.socket":  doc.Docker.Socket,
	}
	for _, key := range slices.Sorted(maps.Keys(paths)) {
		if !filepath.IsAbs(paths[key]) || strings.ContainsRune(paths[key], 0) {
			return invalid("%s must be an absolute path", key)
		}
	}

	control := filepath.Clean(doc.ControlSocket)
	state := filepath.Clean(doc.StateDir)
	engine := filepath.Clean(doc.Docker.Socket)

	if control == engine {
		return invalid("control_socket must differ from docker.socket")
	}

	if control != doc.ControlSocket || control == "/" {
		return invalid("control_socket must be a clean file path")
	}

	// MkdirAll can create intermediate directories even when a later ".."
	// would remove them from the cleaned path, masking a socket collision.
	if strings.Contains(doc.StateDir+"/", "/../") {
		return invalid("state_dir must not contain '..' components")
	}

	if within(control, state) {
		return invalid("control_socket must be outside state_dir")
	}

	if within(engine, state) {
		return invalid("docker.socket must be outside state_dir")
	}

	// Managed mode creates both files. Neither can double as a directory.
	// The journal can be a sibling of the socket on a single host.
	if within(state, control) || within(state, control+".lock") || within(state, engine) {
		return invalid("state_dir conflicts with a socket or its lock file")
	}

	if within(control, engine) || within(engine, control) || within(engine, control+".lock") {
		return invalid("docker.socket conflicts with control_socket or its lock file")
	}

	return nil
}

func (doc *document) compile() (*Config, error) {
	if doc.Version != 1 {
		return nil, invalid("version must be 1")
	}

	if err := doc.validatePaths(); err != nil {
		return nil, err
	}

	if err := doc.Defaults.Validate(); err != nil {
		return nil, fmt.Errorf("defaults: %w", err)
	}

	if len(doc.Targets) == 0 || len(doc.Plans) == 0 {
		return nil, invalid("targets and plans must both be nonempty")
	}

	cfg := &Config{
		StateDir:      doc.StateDir,
		ControlSocket: doc.ControlSocket,
		DockerSocket:  doc.Docker.Socket,
		Targets:       make(map[string]Target, len(doc.Targets)),
		Plans:         make(map[string]Plan, len(doc.Plans)),
	}

	requires := make(map[string][]string, len(doc.Targets))
	for _, name := range slices.Sorted(maps.Keys(doc.Targets)) {
		target := doc.Targets[name].resolve(doc.Defaults)
		if err := target.validate(name); err != nil {
			return nil, fmt.Errorf("targets.%s: %w", name, err)
		}

		cfg.Targets[name] = target
		requires[name] = target.Requires
	}

	if _, err := graph.Build(requires); err != nil {
		return nil, fmt.Errorf("targets: %w", err)
	}

	for _, name := range slices.Sorted(maps.Keys(doc.Plans)) {
		plan, err := doc.Plans[name].compile(name, cfg.Targets)
		if err != nil {
			return nil, fmt.Errorf("plans.%s: %w", name, err)
		}

		cfg.Plans[name] = plan
	}

	return cfg, nil
}

// within reports whether path equals dir or lies below it.
func within(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)

	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../")
}

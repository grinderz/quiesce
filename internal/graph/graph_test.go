package graph_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/graph"
)

func TestBuild(t *testing.T) {
	t.Parallel()

	requires := map[string][]string{
		"db":        nil,
		"api":       {"db"},
		"jobs":      {"db"},
		"exporter":  {"db"},
		"frontend":  {"jobs", "api"},
		"downloads": nil,
	}

	got, err := graph.Build(requires)
	if err != nil {
		t.Fatal(err)
	}

	want := graph.Order{
		Start: [][]string{{"db", "downloads"}, {"api", "exporter", "jobs"}, {"frontend"}},
		Stop:  [][]string{{"downloads", "exporter", "frontend"}, {"api", "jobs"}, {"db"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Build() = %#v, want %#v", got, want)
	}
}

func TestBuildInvalid(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		requires map[string][]string
		want     string
	}{
		{"missing", map[string][]string{"app": {"db"}}, `target "app" requires unknown target "db"`},
		{"self", map[string][]string{"app": {"app"}}, `target "app" requires itself`},
		{
			"duplicate",
			map[string][]string{"app": {"db", "cache", "db"}, "cache": nil, "db": nil},
			`target "app" has duplicate dependency "db"`,
		},
		{
			"cycle with downstream client",
			map[string][]string{"app": {"db"}, "db": {"cache", "index"}, "cache": nil, "index": {"db"}},
			"dependency cycle: db -> index -> db",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := graph.Build(tc.requires)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Build() error = %v, want %q", err, tc.want)
			}

			if len(got.Start)+len(got.Stop) != 0 {
				t.Errorf("unexpected partial order: %#v", got)
			}
		})
	}
}

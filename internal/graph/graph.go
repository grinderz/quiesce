// Package graph orders service transitions by their declared dependencies.
package graph

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

var (
	errInvalidEdge = errors.New("invalid dependency")
	errCycle       = errors.New("dependency cycle")
)

// Order groups targets that can transition in parallel, sorted by name within each wave.
type Order struct {
	Start [][]string
	Stop  [][]string
}

// Build schedules each target as early as its prerequisites allow.
// The two directions are independent so an isolated target is first in both.
func Build(requires map[string][]string) (Order, error) {
	names := slices.Sorted(maps.Keys(requires))
	clients := make(map[string][]string, len(names))

	for _, name := range names {
		seen := make(map[string]bool, len(requires[name]))

		for _, dep := range requires[name] {
			_, exists := requires[dep]

			switch {
			case !exists:
				return Order{}, fmt.Errorf("%w: target %q requires unknown target %q", errInvalidEdge, name, dep)
			case name == dep:
				return Order{}, fmt.Errorf("%w: target %q requires itself", errInvalidEdge, name)
			case seen[dep]:
				return Order{}, fmt.Errorf("%w: target %q has duplicate dependency %q", errInvalidEdge, name, dep)
			}

			seen[dep] = true
			clients[dep] = append(clients[dep], name)
		}
	}

	start, blocked := waves(names, requires, clients)
	if len(blocked) != 0 {
		return Order{}, fmt.Errorf("%w: %s", errCycle, cyclePath(blocked, requires))
	}

	stop, _ := waves(names, clients, requires)

	return Order{Start: start, Stop: stop}, nil
}

// waves implements Kahn's algorithm, retaining the unmet counts for cycle diagnostics.
func waves(names []string, before, after map[string][]string) ([][]string, map[string]int) {
	pending := make(map[string]int, len(names))

	var ready []string

	for _, name := range names {
		pending[name] = len(before[name])
		if pending[name] == 0 {
			ready = append(ready, name)
		}
	}

	var result [][]string

	for len(ready) > 0 {
		wave := ready
		ready = nil

		slices.Sort(wave)
		result = append(result, wave)

		for _, name := range wave {
			delete(pending, name)

			for _, next := range after[name] {
				pending[next]--
				if pending[next] == 0 {
					ready = append(ready, next)
				}
			}
		}
	}

	return result, pending
}

// Every blocked node has a blocked prerequisite. Follow those links until a
// name repeats and omit the prefix that merely leads to the cycle.
func cyclePath(blocked map[string]int, requires map[string][]string) string {
	name := slices.Min(slices.Collect(maps.Keys(blocked)))
	positions := make(map[string]int)

	var path []string

	for {
		if pos, seen := positions[name]; seen {
			return strings.Join(append(path[pos:], name), " -> ")
		}

		positions[name] = len(path)
		path = append(path, name)

		for _, dep := range requires[name] {
			if blocked[dep] > 0 {
				name = dep

				break
			}
		}
	}
}

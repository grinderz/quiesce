package main

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/grinderz/quiesce/internal/control"
	"github.com/grinderz/quiesce/internal/coordinator"
)

func TestHookExitCode(t *testing.T) {
	t.Parallel()

	warning := fmt.Errorf("%w: db changed", control.ErrInconsistent)
	for _, tc := range []struct {
		err  error
		want int
	}{
		{warning, 3},
		{errors.Join(errors.Join(warning, nil), nil), 3},
		{errors.Join(errors.Join(warning, io.ErrClosedPipe), nil), 1},
		{control.ErrRejected, 1},
		{coordinator.ErrInconsistent, 1}, // recover has no ticket to acknowledge.
	} {
		if got := exitCode(tc.err); got != tc.want {
			t.Errorf("exitCode(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

package cli_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/cli"
)

func TestValidate(t *testing.T) {
	t.Parallel()

	const input = `version: 1
targets:
  app: {docker: {container: app}, requires: [db]}
  db: {docker: {container: db}}
plans:
  weekly: {targets: [app, db]}
  daily: {targets: [db]}
`

	const order = `Valid configuration (targets=2, plans=2)
daily
  stop   db
  start  db
weekly
  stop   app -> db
  start  db -> app
`

	for _, tc := range []struct {
		name    string
		args    []string
		stdin   string
		stdout  string
		wantErr string
	}{
		{
			name:   "file",
			args:   []string{"--config", "../../examples/quiesce.yaml"},
			stdout: "Valid configuration (targets=4, plans=1)\n",
		},
		{
			name:   "stdin with sorted plans",
			args:   []string{"-c", "-", "--show-order"},
			stdin:  input,
			stdout: order,
		},
		{
			name:    "invalid stdin",
			args:    []string{"-c", "-"},
			stdin:   "version: 2",
			wantErr: "version must be 1",
		},
		{
			name:    "missing file",
			args:    []string{"-c", filepath.Join(t.TempDir(), "missing.yaml")},
			wantErr: "missing.yaml",
		},
		{
			name:    "unexpected argument",
			args:    []string{"extra"},
			wantErr: "extra",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			cmd := cli.NewRoot()
			cmd.SetIn(strings.NewReader(tc.stdin))
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs(append([]string{"validate"}, tc.args...))

			err := cmd.Execute()
			if tc.wantErr == "" {
				if err != nil || stderr.Len() > 0 {
					t.Fatalf("unexpected error %v, stderr %q", err, stderr.String())
				}
			} else if err == nil || !strings.Contains(stderr.String(), tc.wantErr) {
				t.Fatalf("error %v, stderr %q, want %q", err, stderr.String(), tc.wantErr)
			}

			if got := stdout.String(); got != tc.stdout {
				t.Errorf("stdout %q, want %q", got, tc.stdout)
			}
		})
	}
}

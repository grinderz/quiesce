package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/grinderz/quiesce/internal/control"
)

var (
	errStatePath   = errors.New("--state-dir must be an absolute path")
	errStateSource = errors.New("choose either --state-dir or --config")
)

func newStatus(path *string) *cobra.Command {
	var (
		client control.Client
		dir    string
		asJSON bool
	)

	status := &cobra.Command{
		Use:   "status",
		Short: "Read the current run from a local journal or a Quiesce daemon",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			report, err := queryStatus(cmd, *path, dir, client)
			if err != nil {
				return err
			}

			return writeStatus(cmd.OutOrStdout(), report, asJSON)
		},
	}
	socketFlag(status, &client.Socket)
	status.Flags().StringVar(&dir, "state-dir", "", "absolute journal directory to read without a configuration file")
	status.Flags().BoolVar(&asJSON, "json", false, "print status as JSON")

	return status
}

func queryStatus(cmd *cobra.Command, path, dir string, client control.Client) (control.Status, error) {
	flags := cmd.Flags()
	switch {
	case flags.Changed("socket"):
		if flags.Changed("config") || flags.Changed("state-dir") {
			return control.Status{}, errSocketSource
		}

		return client.Status(cmd.Context())
	case flags.Changed("state-dir"):
		if flags.Changed("config") {
			return control.Status{}, errStateSource
		}

		if !filepath.IsAbs(dir) {
			return control.Status{}, errStatePath
		}

		return control.ReadStatus(dir)
	default:
		cfg, err := load(path, cmd.InOrStdin())
		if err != nil {
			return control.Status{}, err
		}

		return control.ReadStatus(cfg.StateDir)
	}
}

func writeStatus(w io.Writer, report control.Status, asJSON bool) error {
	if asJSON {
		if err := json.NewEncoder(w).Encode(report); err != nil {
			return fmt.Errorf("write status JSON: %w", err)
		}

		return nil
	}

	var out strings.Builder
	fmt.Fprintf(&out, "Phase    %s\n", report.Phase)

	if report.RunID != "" {
		pending := "-"
		if len(report.Pending) > 0 {
			pending = strings.Join(report.Pending, ", ")
		}

		fmt.Fprintf(&out, "Run ID   %s\nPlan     %s\nElapsed  %s\nPending  %s\n",
			report.RunID, report.Plan, report.Elapsed, pending)

		if report.ActionRef != "" {
			fmt.Fprintf(&out, "Action   %s\n", report.ActionRef)
		}

		if report.Error != "" {
			fmt.Fprintf(&out, "Error    %s\n", report.Error)
		}

		if report.Warning != "" {
			fmt.Fprintf(&out, "Warning  %s\n", report.Warning)
		}
	}

	if _, err := io.WriteString(w, out.String()); err != nil {
		return fmt.Errorf("write status: %w", err)
	}

	return nil
}

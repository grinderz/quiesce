package cli

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/grinderz/quiesce/internal/control"
)

func newPlan(path *string) *cobra.Command {
	var client control.Client

	cmd := &cobra.Command{
		Use:   "plan NAME",
		Short: "Preview stop and start groups locally or through Quiesce",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("socket") {
				if cmd.Flags().Changed("config") {
					return errSocketSource
				}

				preview, err := client.Plan(cmd.Context(), args[0])
				if err != nil {
					return err
				}

				return writePreview(cmd.OutOrStdout(), preview)
			}

			cfg, err := load(*path, cmd.InOrStdin())
			if err != nil {
				return err
			}

			preview, err := control.InspectPlan(cmd.Context(), cfg, args[0])
			if err != nil {
				return err
			}

			return writePreview(cmd.OutOrStdout(), preview)
		},
	}

	socketFlag(cmd, &client.Socket)

	return cmd
}

func writePreview(w io.Writer, preview control.Preview) error {
	const padding = 2

	var buf strings.Builder
	buf.WriteString("Target\tContainer\tState\tHealth\tStop wave\tStart wave\tReady\n")

	for _, row := range preview.Rows {
		health := row.Health
		if health == "" {
			health = "-"
		}

		fmt.Fprintf(&buf, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			row.Target, row.Container, row.State, health, wave(row.StopWave), wave(row.StartWave), row.Ready)
	}

	if owner := preview.HookOwner; owner != nil {
		fmt.Fprintf(&buf, "\nHook owner  %s (%s)\n", owner.Name, owner.State)
	}

	table := tabwriter.NewWriter(w, 0, 0, padding, ' ', 0)
	if _, err := io.WriteString(table, buf.String()); err != nil {
		return fmt.Errorf("write preview: %w", err)
	}

	if err := table.Flush(); err != nil {
		return fmt.Errorf("flush preview: %w", err)
	}

	return nil
}

func wave(number int) string {
	if number == 0 {
		return "-"
	}

	return strconv.Itoa(number)
}

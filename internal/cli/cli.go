// Package cli provides the Quiesce command line.
package cli

import (
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/grinderz/quiesce/internal/config"
)

// NewRoot creates an independent command tree for each invocation.
func NewRoot() *cobra.Command {
	root := &cobra.Command{
		Use:               "quiesce",
		Short:             "Coordinate service downtime for backups",
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
	}

	path := root.PersistentFlags().StringP("config", "c", "./quiesce.yaml", "configuration file, or - for stdin")

	var showOrder bool

	validate := &cobra.Command{
		Use:   "validate",
		Short: "Check a YAML configuration without contacting Docker",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := load(*path, cmd.InOrStdin())
			if err != nil {
				return err
			}

			_, err = io.WriteString(cmd.OutOrStdout(), report(cfg, showOrder))
			if err != nil {
				return fmt.Errorf("write validation result: %w", err)
			}

			return nil
		},
	}
	validate.Flags().BoolVar(&showOrder, "show-order", false, "show stop and start groups for each plan")
	root.AddCommand(validate, newPlan(path), newStatus(path), newServe(path), newBegin(), newEnd(), newRecover(path))

	return root
}

func load(path string, stdin io.Reader) (*config.Config, error) {
	if path == "-" {
		return config.Decode(stdin)
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open configuration: %w", err)
	}

	cfg, err := config.Decode(file)
	closeErr := file.Close()

	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	if closeErr != nil {
		return nil, fmt.Errorf("close configuration: %w", closeErr)
	}

	return cfg, nil
}

func report(cfg *config.Config, showOrder bool) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Valid configuration (targets=%d, plans=%d)\n", len(cfg.Targets), len(cfg.Plans))

	if showOrder {
		for _, name := range slices.Sorted(maps.Keys(cfg.Plans)) {
			order := cfg.Plans[name].Order
			fmt.Fprintf(&out, "%s\n  stop   %s\n  start  %s\n", name, groups(order.Stop), groups(order.Start))
		}
	}

	return out.String()
}

func groups(waves [][]string) string {
	parts := make([]string, len(waves))
	for i, wave := range waves {
		parts[i] = strings.Join(wave, ", ")
	}

	return strings.Join(parts, " -> ")
}

package cli

import (
	"errors"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/grinderz/quiesce/internal/control"
)

var errSocketSource = errors.New("--socket cannot be combined with --config or --state-dir")

func newServe(path *string) *cobra.Command {
	var manage bool

	serve := &cobra.Command{
		Use:   "serve",
		Short: "Serve status and plans, optionally manage backups and recovery",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := load(*path, cmd.InOrStdin())
			if err != nil {
				return err
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			if manage {
				return control.Manage(ctx, cfg, cmd.ErrOrStderr())
			}

			return control.Serve(ctx, cfg, cmd.ErrOrStderr())
		},
	}
	serve.Flags().BoolVar(&manage, "manage", false, "enable begin, end and automatic Docker recovery")

	return serve
}

func socketFlag(cmd *cobra.Command, socket *string) {
	cmd.Flags().
		StringVar(socket, "socket", "", "query a daemon at this Unix socket without reading local configuration")
}

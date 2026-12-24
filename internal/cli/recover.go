package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/docker"
	"github.com/grinderz/quiesce/internal/journal"
)

var errConfirmation = errors.New("recover requires --run-id and --confirm-backup-ended")

func newRecover(path *string) *cobra.Command {
	var (
		id        string
		confirmed bool
		override  coordinator.Override
	)

	cmd := &cobra.Command{
		Use:   "recover",
		Short: "Resume a specific local run after independently confirming the backup has ended",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == "" || !confirmed {
				return errConfirmation
			}

			if cmd.Flags().Changed("confirm-actions-settled") && override.SettledAt == "" {
				return fmt.Errorf("%w: supply the action reference from status", errConfirmation)
			}

			cfg, err := load(*path, cmd.InOrStdin())
			if err != nil {
				return err
			}

			runtime, err := docker.NewRuntime(cfg.DockerSocket)
			if err != nil {
				return err
			}

			ctx, cancel := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer cancel()

			manager := coordinator.Coordinator{Runtime: runtime}
			err = recoverRun(ctx, manager, cfg.StateDir, id, override)

			return errors.Join(err, runtime.Close())
		},
	}
	cmd.Flags().StringVar(&id, "run-id", "", "active run ID from status")
	cmd.Flags().
		BoolVar(&confirmed, "confirm-backup-ended", false, "confirm no backup process can still read these data")
	cmd.Flags().StringVar(&override.SettledAt, "confirm-actions-settled", "",
		"confirm all outstanding Docker requests have finished for the action reference from status")
	cmd.Flags().StringSliceVar(&override.Release, "release", nil,
		"leave these targets in their current state, for example after a replacement")

	return cmd
}

func recoverRun(
	ctx context.Context, manager coordinator.Coordinator, dir, id string, override coordinator.Override,
) error {
	if override.SettledAt != "" {
		// The lock holder can dispatch a recorded intent without changing
		// its attempt counter. Never queue a claim that it already settled.
		err := manager.FinishWith(ctx, dir, id, override)
		if errors.Is(err, journal.ErrBusy) {
			return fmt.Errorf("verify outstanding Docker requests again: %w", err)
		}

		return err
	}

	return whenUnlocked(ctx, dir, func(seen *journal.Run) error {
		override.Observed = seen

		return manager.FinishWith(ctx, dir, id, override)
	})
}

// A managed daemon checks an active run every few seconds and holds the
// journal lock only briefly. Retry instead of failing on such an overlap.
func whenUnlocked(ctx context.Context, dir string, fn func(*journal.Run) error) error {
	const (
		wait = 30 * time.Second
		poll = 500 * time.Millisecond
	)

	// Snapshot once, outside the retry loop. FinishWith compares it
	// under the writer lock so a later grant cannot inherit consent.
	seen, err := journal.Read(dir)
	if err != nil {
		return err
	}

	deadline := time.Now().Add(wait)

	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("wait for the journal lock: %w", err)
		}

		err := fn(seen)
		if !errors.Is(err, journal.ErrBusy) || time.Now().After(deadline) {
			return err
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for the journal lock: %w", errors.Join(err, ctx.Err()))
		case <-time.After(poll):
		}
	}
}

package coordinator_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/coordinator"
)

// A v1 run can still own stopped writers. Reusing the state volume must
// neither hide that run nor let the new daemon attempt its recovery.
func TestUpgradeBlocksActiveRun(t *testing.T) {
	t.Parallel()

	for _, warning := range []bool{false, true} {
		t.Run(fmt.Sprintf("warning=%t", warning), func(t *testing.T) {
			t.Parallel()
			checkPreviousRun(t, warning)
		})
	}
}

func checkPreviousRun(t *testing.T, warning bool) {
	t.Helper()

	cfg, fake := scenario(t)
	manager := coordinator.Coordinator{Runtime: fake}

	if _, err := manager.Begin(t.Context(), cfg, "daily", "old-ticket"); err != nil {
		t.Fatal(err)
	}

	run := readRun(t, cfg.StateDir)
	run.Version, run.Phase = 1, "resuming"

	previous, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}

	if warning {
		// Put the removed field first so the diagnosis cannot depend on key order.
		previous = append([]byte(`{"warning":"db changed during the backup",`), previous[1:]...)
	}

	path := filepath.Join(cfg.StateDir, "active.json")
	if err := os.WriteFile(path, previous, 0o600); err != nil {
		t.Fatal(err)
	}

	fake.actions = nil

	const want = "unsupported version 1, finish recovery with the original daemon"
	if err := manager.Recover(t.Context(), cfg.StateDir); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("recover: got %v, want %q", err, want)
	}

	_, err = manager.Begin(t.Context(), cfg, "daily", "new-ticket")
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("begin: got %v, want %q", err, want)
	}

	current, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(previous, current) || len(fake.actions) != 0 {
		t.Fatalf("v1 state changed, actions %v, read error %v", fake.actions, err)
	}
}

func TestUpgradeIgnoresPreviousReceipt(t *testing.T) {
	t.Parallel()

	const old = "previous-ticket"

	key := sha256.Sum256([]byte("daily\x00" + old))

	for name, previous := range map[string]string{
		"clean":   fmt.Sprintf(`"%x"`, key),
		"warning": fmt.Sprintf(`{"key":"%x","warning":"db changed during the backup"}`, key),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)

			path := filepath.Join(cfg.StateDir, "last-end.json")
			if err := os.WriteFile(path, []byte(previous), 0o600); err != nil {
				t.Fatal(err)
			}

			manager := coordinator.Coordinator{Runtime: fake}
			if err := manager.End(t.Context(), cfg.StateDir, "daily", old); !errors.Is(err, coordinator.ErrTicket) {
				t.Fatalf("unexpected result for a v1 ticket: %v", err)
			}

			begin(t, cfg, fake)

			if err := manager.End(t.Context(), cfg.StateDir, "daily", testTicket); err != nil {
				t.Fatal(err)
			}

			if data, err := os.ReadFile(path); err != nil || string(data) != previous {
				t.Fatalf("previous receipt changed: %v", err)
			}
		})
	}
}

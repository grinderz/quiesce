package control

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestManagedBind(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "control.sock")
	bind := func() net.Listener {
		t.Helper()

		socket, err := listenManaged(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}

		return socket
	}

	first := bind()

	if _, err := listenManaged(t.Context(), path); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("managed takeover of live endpoint: %v", err)
	}

	// Simulate process death. The kernel closes the socket, but the
	// normal shutdown path does not get to unlink the socket file.
	bound, ok := first.(*boundSocket)
	if !ok {
		t.Fatal("missing bound socket")
	}

	if err := bound.Listener.Close(); err != nil {
		t.Fatal(err)
	}

	if err := bind().Close(); err != nil {
		t.Fatal(err)
	}

	// A replacement socket left by another process must survive, even
	// if it is now orphaned, is private and has the same UID.
	other, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	replacement, ok := other.(*boundSocket)
	if !ok {
		t.Fatal("missing replacement")
	}

	if err := replacement.Listener.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := listenManaged(t.Context(), path); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("orphan without matching marker: %v", err)
	}

	if current, err := os.Lstat(path); err != nil || !os.SameFile(replacement.info, current) {
		t.Fatal("unrelated orphan was removed")
	}
}

func TestManagedBindRefusesUntrustedFiles(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"control.sock", "control.sock.lock"} {
		dir := t.TempDir()

		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
			t.Fatal(err)
		}

		if _, err := listenManaged(t.Context(), filepath.Join(dir, "control.sock")); err == nil {
			t.Errorf("occupied path accepted: %s", name)
		}

		if data, err := os.ReadFile(path); err != nil || string(data) != "existing" {
			t.Errorf("occupied path modified: %s", name)
		}
	}
}

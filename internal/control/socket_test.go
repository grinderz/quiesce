package control

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestListenPrivate(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "private")
	path := filepath.Join(dir, "control.sock")

	listener, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
	}()

	for name, mode := range map[string]os.FileMode{dir: 0o700, path: 0o600} {
		info, err := os.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}

		if info.Mode().Perm() != mode {
			t.Errorf("%s has mode %o, want %o", name, info.Mode().Perm(), mode)
		}
	}

	if _, err := listen(t.Context(), path); err == nil {
		t.Fatal("second bind succeeded")
	}

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", path)
	if err != nil {
		t.Fatal(err)
	}

	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path after close: %v", err)
	}
}

func TestListenDirectory(t *testing.T) {
	t.Parallel()

	if _, err := listen(t.Context(), "control.sock"); !errors.Is(err, errSocketPath) {
		t.Fatalf("relative path: %v", err)
	}

	dir := t.TempDir()

	path := filepath.Join(dir, "control.sock")
	if err := os.Chmod(dir, 0o770); err != nil {
		t.Fatal(err)
	}

	if _, err := listen(t.Context(), path); !errors.Is(err, errSocketDir) {
		t.Fatalf("group-writable directory: %v", err)
	}

	info, err := os.Lstat(dir)
	if err != nil || info.Mode().Perm() != 0o770 {
		t.Fatalf("changed existing directory: %v, %v", info, err)
	}

	link := filepath.Join(t.TempDir(), "control")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}

	if _, err := listen(t.Context(), filepath.Join(link, "control.sock")); !errors.Is(err, errSocketDir) {
		t.Fatalf("symlinked directory: %v", err)
	}
}

func TestListenCollision(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	link := filepath.Join(dir, "link")
	stale := filepath.Join(dir, "stale.sock")

	if err := os.WriteFile(file, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}

	orphan, err := net.ListenUnix("unix", &net.UnixAddr{Name: stale, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}

	orphan.SetUnlinkOnClose(false)

	if err := orphan.Close(); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{file, link, stale} {
		original, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := listen(t.Context(), path); err == nil {
			t.Fatalf("occupied path accepted: %s", path)
		}

		got, err := os.Lstat(path)
		if err != nil || !os.SameFile(original, got) || original.Mode() != got.Mode() {
			t.Errorf("occupied path changed: %s", path)
		}
	}
}

func TestListenReplacement(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "control.sock")

	first, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	next, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Lstat(path); err != nil {
		t.Errorf("replacement lost: %v", err)
	}

	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestListenSimultaneous(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "control.sock")

	type claim struct {
		listener net.Listener
		err      error
	}

	start := make(chan struct{})
	results := make(chan claim, 2)

	for range 2 {
		go func() {
			<-start

			bound, err := listen(t.Context(), path)
			results <- claim{bound, err}
		}()
	}

	close(start)

	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}

	if first.err != nil || !errors.Is(second.err, syscall.EADDRINUSE) {
		t.Fatalf("want exactly one listener and one occupied address, got %v and %v", first.err, second.err)
	}

	if err := first.listener.Close(); err != nil {
		t.Fatal(err)
	}
}

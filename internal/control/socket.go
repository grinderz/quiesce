package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	socketMode  = 0o600
	dirMode     = 0o700
	sharedWrite = 0o022
)

var (
	errSocketPath = errors.New("control socket must be an absolute, clean path")
	errSocketDir  = errors.New(
		"control socket directory must be owned by the daemon user and writable only by that user",
	)
	errSocketMode = errors.New("expected a private Unix socket")
)

// Bind is the only ownership claim. An existing socket may still belong to
// another process even if connecting to it currently fails.
func listen(ctx context.Context, path string) (net.Listener, error) {
	if !filepath.IsAbs(path) || path != filepath.Clean(path) {
		return nil, errSocketPath
	}

	if err := prepareDirectory(filepath.Dir(path)); err != nil {
		return nil, err
	}

	cfg := net.ListenConfig{Control: restrictSocket}

	listener, err := cfg.Listen(ctx, "unix", path)
	if errors.Is(err, unix.EADDRINUSE) {
		return nil, fmt.Errorf("socket %q exists, check for another daemon or a stale socket: %w", path, err)
	}

	if err != nil {
		return nil, fmt.Errorf("listen on %q: %w", path, err)
	}

	// Go normally unlinks by name on Close, which could erase a replacement.
	bound, ok := listener.(*net.UnixListener)
	if !ok {
		return nil, errors.Join(errSocketMode, listener.Close())
	}

	bound.SetUnlinkOnClose(false)

	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("stat control socket: %w", errors.Join(err, listener.Close()))
	}

	socket := &boundSocket{Listener: listener, path: path, info: info}
	if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != socketMode {
		return nil, errors.Join(errSocketMode, socket.Close())
	}

	return socket, nil
}

func prepareDirectory(dir string) error {
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return fmt.Errorf("create control socket directory: %w", err)
	}

	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat control socket directory: %w", err)
	}

	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || int(stat.Uid) != os.Geteuid() || info.Mode().Perm()&sharedWrite != 0 {
		return fmt.Errorf("%q: %w", dir, errSocketDir)
	}

	return nil
}

// Linux derives the pathname's initial mode from the socket inode at bind.
// Restrict the descriptor before bind without changing the process umask.
func restrictSocket(_, _ string, raw syscall.RawConn) error {
	var modeErr error

	err := raw.Control(func(fd uintptr) {
		modeErr = unix.Fchmod(int(fd), socketMode)
	})

	return errors.Join(err, modeErr)
}

type boundSocket struct {
	net.Listener

	path string
	info os.FileInfo
	once sync.Once
}

func (s *boundSocket) Close() error {
	var closeErr error

	s.once.Do(func() {
		info, err := os.Lstat(s.path)
		if err == nil && info.Mode()&os.ModeSocket != 0 && os.SameFile(info, s.info) {
			err = os.Remove(s.path)
		}

		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}

		closeErr = errors.Join(err, s.Listener.Close())
	})

	return closeErr
}

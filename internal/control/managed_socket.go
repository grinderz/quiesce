package control

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var validMarker = regexp.MustCompile(`^quiesce( [0-9a-f]{16}){4}\n$`)

// A managed daemon must be restartable after SIGKILL. Serialize the bind
// and record the precise socket identity. A failed dial alone is not proof
// of ownership, and an unrecognized path is never removed.
func listenManaged(ctx context.Context, path string) (net.Listener, error) {
	if !filepath.IsAbs(path) || path != filepath.Clean(path) {
		return nil, errSocketPath
	}

	if err := prepareDirectory(filepath.Dir(path)); err != nil {
		return nil, err
	}

	marker, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW|unix.O_NONBLOCK, socketMode)
	if err != nil {
		return nil, fmt.Errorf("open control socket lock: %w", err)
	}
	defer func() { _ = marker.Close() }()

	if err := unix.Flock(int(marker.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, fmt.Errorf("lock control socket: %w", err)
	}

	if err := reclaim(ctx, marker, path); err != nil {
		return nil, err
	}

	listener, err := listen(ctx, path)
	if err != nil {
		return nil, err
	}

	info, err := os.Lstat(path)
	if err == nil {
		_, err = marker.WriteAt([]byte(identity(info)), 0)
	}

	if err != nil {
		return nil, fmt.Errorf("record control socket: %w", errors.Join(err, listener.Close()))
	}

	return listener, nil
}

func identity(info os.FileInfo) string {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(stat.Uid) != os.Geteuid() || info.Mode() != os.ModeSocket|socketMode {
		return ""
	}

	return fmt.Sprintf("quiesce %016x %016x %016x %016x\n", stat.Dev, stat.Ino, stat.Ctim.Sec, stat.Ctim.Nsec)
}

func reclaim(ctx context.Context, marker *os.File, path string) error {
	file, err := marker.Stat()
	if err != nil {
		return fmt.Errorf("stat socket lock: %w", err)
	}

	stat, ok := file.Sys().(*syscall.Stat_t)
	if !ok || int(stat.Uid) != os.Geteuid() || stat.Nlink != 1 || file.Mode() != socketMode {
		return errSocketMode
	}

	const limit = 128

	data, err := io.ReadAll(io.LimitReader(marker, limit))
	if err != nil {
		return fmt.Errorf("read socket lock: %w", err)
	}

	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if len(data) != 0 && !validMarker.Match(data) {
			return errSocketMode
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("stat control socket: %w", err)
	}

	if len(data) == 0 || string(data) != identity(info) {
		return unix.EADDRINUSE
	}

	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", path)
	if err == nil {
		return errors.Join(unix.EADDRINUSE, conn.Close())
	}

	if !errors.Is(err, unix.ECONNREFUSED) {
		return fmt.Errorf("probe control socket: %w", err)
	}

	now, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, now) {
		return unix.EADDRINUSE
	}

	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove orphaned control socket: %w", err)
	}

	return nil
}

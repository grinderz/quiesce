package cli

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/control"
)

type hook string

type hookRequest func(action hook, secret string) error

const (
	beginHook hook = "begin"
	endHook   hook = "end"

	ticketMode = 0o600
)

var (
	errHookSocket  = errors.New("--socket must be an absolute path")
	errTicketPath  = errors.New("--ticket must be an absolute, clean file path distinct from the socket")
	errTicketDir   = errors.New("ticket directory must be owned by the client and writable only by that user")
	errTicketFile  = errors.New("expected a private, client-owned regular ticket file with mode 0600")
	errTicket      = errors.New("invalid ticket contents")
	errTicketMoved = errors.New("ticket path changed, check the active run before reusing this path")
)

func newBegin() *cobra.Command {
	return newHook(beginHook, "Stop a plan for a backup and save a private ticket")
}

func newEnd() *cobra.Command {
	return newHook(endHook, "Resume a plan after the backup has ended")
}

func newHook(action hook, short string) *cobra.Command {
	var (
		client control.Client
		path   string
	)

	cmd := &cobra.Command{
		Use:   string(action) + " PLAN",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("config") {
				return errSocketSource
			}

			if !filepath.IsAbs(client.Socket) {
				return errHookSocket
			}

			if path == filepath.Clean(client.Socket) {
				return errTicketPath
			}

			if err := config.ValidatePlanName(args[0]); err != nil {
				return err
			}

			return action.withTicket(path, func(op hook, secret string) error {
				if op == endHook {
					return client.End(cmd.Context(), args[0], secret)
				}

				id, err := client.Begin(cmd.Context(), args[0], secret)
				if err != nil {
					return err
				}

				if _, err := fmt.Fprintln(cmd.OutOrStdout(), id); err != nil {
					return fmt.Errorf("write run ID: %w", err)
				}

				return nil
			})
		},
	}
	cmd.Flags().StringVar(&client.Socket, "socket", config.DefaultControlSocket, "absolute path to the daemon socket")
	cmd.Flags().StringVar(&path, "ticket", "", "absolute path to the private ticket file")

	return cmd
}

// Keep the same directory and file open across the request. The lock prevents
// concurrent hooks from consuming a ticket while begin can still fail.
func (action hook) withTicket(path string, request hookRequest) (err error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return errTicketPath
	}

	dir, err := openTicketDir(filepath.Dir(path))
	if err != nil {
		return err
	}

	var granted string

	defer func() {
		err = errors.Join(err, unix.Close(dir))
		// A late close error also denies permission. We can still end our
		// run, but no longer have the descriptors to verify an unlink.
		if granted != "" && err != nil {
			err = request.abortBegin(granted, err, nil)
		}
	}()

	flags := unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK
	if action == beginHook {
		flags |= unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL
	}

	name := filepath.Base(path)

	ticketFD, err := unix.Openat(dir, name, flags, ticketMode)
	if err != nil {
		return fmt.Errorf("open ticket %q: %w", path, err)
	}

	file := os.NewFile(uintptr(ticketFD), path)
	defer func() { err = errors.Join(err, file.Close()) }()

	if err := action.lockTicket(dir, name, ticketFD); err != nil {
		return err
	}

	secret, err := action.secret(file, dir)
	if err != nil {
		if action == beginHook {
			return errors.Join(err, removeTicket(dir, name, ticketFD))
		}

		return err
	}

	remove := func() error { return removeTicket(dir, name, ticketFD) }

	err = request(action, secret)
	switch {
	case action == endHook:
		if err == nil || control.IsEndWarning(err) {
			return errors.Join(err, remove())
		}

		return err
	case errors.Is(err, control.ErrRejected), errors.Is(err, control.ErrNotSent):
		return errors.Join(err, remove())
	case err != nil:
		return request.abortBegin(secret, err, remove)
	}

	if err := checkTicket(dir, name, ticketFD); err != nil {
		return request.abortBegin(secret, err, nil)
	}

	granted = secret

	return nil
}

// Only this begin's fresh secret can release its run. Never read a replacement
// ticket or let a successful end turn a failed begin into permission to read.
func (request hookRequest) abortBegin(secret string, cause error, remove func() error) error {
	endErr := request(endHook, secret)
	if endErr != nil && !control.IsEndWarning(endErr) {
		return errors.Join(cause, fmt.Errorf("automatic end failed, check status and ticket: %w", endErr))
	}

	if remove == nil {
		return errors.Join(fmt.Errorf("automatic end acknowledged, check ticket path: %w", cause), endErr)
	}

	return errors.Join(fmt.Errorf("automatic end acknowledged after begin failure: %w", cause), endErr, remove())
}

func openTicketDir(path string) (int, error) {
	dir, err := unix.Openat2(unix.AT_FDCWD, path, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return -1, fmt.Errorf("open ticket directory: %w", err)
	}

	var stat unix.Stat_t
	if err := unix.Fstat(dir, &stat); err != nil {
		return -1, fmt.Errorf("stat ticket directory: %w", errors.Join(err, unix.Close(dir)))
	}

	const sharedWrite = 0o022

	if int(stat.Uid) != os.Geteuid() || stat.Mode&sharedWrite != 0 {
		return -1, errors.Join(errTicketDir, unix.Close(dir))
	}

	return dir, nil
}

func (action hook) lockTicket(dir int, name string, ticketFD int) error {
	if err := unix.Flock(ticketFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lock ticket: %w", err)
	}

	// A restrictive umask can strip owner access. Only adjust the file
	// this begin created exclusively. Existing tickets must pass unchanged.
	if action == beginHook {
		if err := unix.Fchmod(ticketFD, ticketMode); err != nil {
			return fmt.Errorf("set ticket permissions: %w", err)
		}
	}

	return checkTicket(dir, name, ticketFD)
}

func checkTicket(dir int, name string, ticketFD int) error {
	var file, current unix.Stat_t

	if err := unix.Fstat(ticketFD, &file); err != nil {
		return fmt.Errorf("stat ticket: %w", err)
	}

	if file.Mode != unix.S_IFREG|ticketMode || file.Nlink != 1 || int(file.Uid) != os.Geteuid() {
		return errTicketFile
	}

	if err := unix.Fstatat(dir, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("stat ticket path: %w", err)
	}

	if current.Dev != file.Dev || current.Ino != file.Ino {
		return errTicketMoved
	}

	return nil
}

func (action hook) secret(file *os.File, dir int) (string, error) {
	if action == beginHook {
		secret := control.NewTicket()
		if _, err := file.WriteString(secret + "\n"); err != nil {
			return "", fmt.Errorf("write ticket: %w", err)
		}

		if err := errors.Join(file.Sync(), unix.Fsync(dir)); err != nil {
			return "", fmt.Errorf("sync ticket: %w", err)
		}

		return secret, nil
	}

	const limit = 128

	data, err := io.ReadAll(io.LimitReader(file, limit))
	if err != nil {
		return "", fmt.Errorf("read ticket: %w", err)
	}

	secret := strings.TrimSuffix(string(data), "\n")
	if !control.ValidTicket(secret) {
		return "", errTicket
	}

	return secret, nil
}

func removeTicket(dir int, name string, ticketFD int) error {
	if err := checkTicket(dir, name, ticketFD); err != nil {
		return err
	}

	if err := unix.Unlinkat(dir, name, 0); err != nil {
		return fmt.Errorf("remove ticket: %w", err)
	}

	if err := unix.Fsync(dir); err != nil {
		return fmt.Errorf("sync ticket directory: %w", err)
	}

	return nil
}

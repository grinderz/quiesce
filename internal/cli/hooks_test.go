package cli

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/grinderz/quiesce/internal/control"
)

func TestHookTicketLifecycle(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "backup.ticket")

	var issued string

	if err := beginHook.withTicket(path, func(_ hook, secret string) error {
		info, err := os.Stat(path)
		if err != nil || info.Mode() != ticketMode {
			t.Fatalf("private ticket missing before begin, got %v, %v", info, err)
		}

		data, err := os.ReadFile(path)
		if err != nil || !control.ValidTicket(secret) || string(data) != secret+"\n" {
			t.Fatalf("begin did not save its secret before the request, error %v", err)
		}

		issued = secret

		for _, action := range []hook{beginHook, endHook} {
			if err := action.withTicket(path, nil); err == nil {
				t.Fatalf("concurrent %s was allowed", action)
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := beginHook.withTicket(path, nil); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second begin got %v", err)
	}

	if err := endHook.withTicket(path, func(_ hook, secret string) error {
		if secret != issued {
			t.Error("end did not use the saved ticket")
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ticket after confirmed end, stat error %v", err)
	}
}

func TestHookFailures(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "backup.ticket")

	for _, cause := range []error{control.ErrRejected, control.ErrNotSent} {
		err := beginHook.withTicket(path, func(op hook, _ string) error {
			if op != beginHook {
				t.Errorf("unexpected %s after %v", op, cause)
			}

			return cause
		})
		if !errors.Is(err, cause) {
			t.Fatalf("expected %v, got %v", cause, err)
		}

		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rejected begin left a ticket, stat error %v", err)
		}
	}

	var issued string

	if err := beginHook.withTicket(path, func(op hook, secret string) error {
		if op == beginHook {
			issued = secret
		}

		return io.ErrUnexpectedEOF
	}); !errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), issued) {
		t.Fatal("uncertain begin failed to preserve the error or leaked a secret")
	}

	rejected := func(hook, string) error { return control.ErrRejected }
	if err := endHook.withTicket(path, rejected); !errors.Is(err, control.ErrRejected) {
		t.Fatalf("rejected end got %v", err)
	}

	if data, err := os.ReadFile(path); err != nil || string(data) != issued+"\n" {
		t.Fatalf("ticket lost after failed end, read error %v", err)
	}
}

func TestEndWarningRemovesTicket(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "backup.ticket")
	if err := beginHook.withTicket(path, func(hook, string) error { return nil }); err != nil {
		t.Fatal(err)
	}

	err := endHook.withTicket(path, func(hook, string) error { return control.ErrInconsistent })
	if !control.IsEndWarning(err) {
		t.Fatalf("lost end warning: %v", err)
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ticket after acknowledged warning, stat error %v", err)
	}
}

func TestHookPreservesReplacement(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "backup.ticket")

	if err := beginHook.withTicket(path, func(hook, string) error { return nil }); err != nil {
		t.Fatal(err)
	}

	const replacement = "replacement"

	err := endHook.withTicket(path, func(hook, string) error {
		if err := os.Rename(path, path+".old"); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(path, []byte(replacement), ticketMode); err != nil {
			t.Fatal(err)
		}

		return control.ErrInconsistent
	})
	if !errors.Is(err, errTicketMoved) || !errors.Is(err, control.ErrInconsistent) || control.IsEndWarning(err) {
		t.Fatalf("replacement was not detected, got %v", err)
	}

	if data, err := os.ReadFile(path); err != nil || string(data) != replacement {
		t.Fatalf("replacement ticket lost, read error %v", err)
	}
}

func TestRejectUnsafeTicket(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "ticket")

	if err := os.WriteFile(path, []byte(strings.Repeat("A", 26)), ticketMode); err != nil {
		t.Fatal(err)
	}

	alias := filepath.Join(dir, "alias")
	if err := os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}

	parent := filepath.Join(dir, "link")
	if err := os.Symlink(dir, parent); err != nil {
		t.Fatal(err)
	}

	for _, action := range []hook{beginHook, endHook} {
		for _, unsafe := range []string{alias, filepath.Join(parent, "ticket"), dir + "/./ticket", "relative"} {
			if err := action.withTicket(unsafe, nil); err == nil {
				t.Errorf("%s accepted unsafe path %q", action, unsafe)
			}
		}
	}

	pipe := filepath.Join(dir, "pipe")
	if err := unix.Mkfifo(pipe, ticketMode); err != nil {
		t.Fatal(err)
	}

	if err := endHook.withTicket(pipe, nil); !errors.Is(err, errTicketFile) {
		t.Errorf("FIFO got %v", err)
	}

	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := endHook.withTicket(path, nil); !errors.Is(err, errTicketFile) {
		t.Errorf("public ticket got %v", err)
	}

	if err := os.Chmod(path, ticketMode); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(path, []byte(strings.Repeat("B", 300)), ticketMode); err != nil {
		t.Fatal(err)
	}

	if err := endHook.withTicket(path, nil); !errors.Is(err, errTicket) {
		t.Errorf("oversized ticket got %v", err)
	}

	if err := os.Link(path, path+".copy"); err != nil {
		t.Fatal(err)
	}

	if err := endHook.withTicket(path, nil); !errors.Is(err, errTicketFile) {
		t.Errorf("ticket with multiple links got %v", err)
	}

	if err := os.Chmod(dir, 0o770); err != nil {
		t.Fatal(err)
	}

	if err := beginHook.withTicket(path+".new", nil); !errors.Is(err, errTicketDir) {
		t.Errorf("shared writable directory got %v", err)
	}
}

func TestHookFlags(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "backup.ticket")

	for _, action := range []string{"begin", "end"} {
		for _, tc := range []struct {
			args []string
			want error
		}{
			{nil, errTicketPath},
			{[]string{"--ticket", "relative"}, errTicketPath},
			{[]string{"--config", "unused.yaml", "--ticket", path}, errSocketSource},
			{[]string{"--socket", "relative", "--ticket", path}, errHookSocket},
			{[]string{"--socket", path, "--ticket", path}, errTicketPath},
		} {
			cmd := NewRoot()
			cmd.SetArgs(append([]string{action, "daily"}, tc.args...))
			cmd.SetErr(io.Discard)

			if err := cmd.ExecuteContext(t.Context()); !errors.Is(err, tc.want) {
				t.Errorf("%s %v returned %v, want %v", action, tc.args, err, tc.want)
			}
		}
	}

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("invalid flags created a ticket, stat error %v", err)
	}
}

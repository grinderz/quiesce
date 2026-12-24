package journal

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// umask affects every goroutine. Change it only in a dedicated child with
// a pre-existing private directory. Verify the modes even when running as root.
func TestRestrictiveJournalUmask(t *testing.T) {
	t.Parallel()

	const key = "QUIESCE_TEST_JOURNAL_UMASK"
	if os.Getenv(key) == "1" {
		dir := t.TempDir()

		previous := unix.Umask(0o777)
		defer unix.Umask(previous)

		checkJournalPermissions(t, dir)

		return
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestRestrictiveJournalUmask$")

	cmd.Env = append(os.Environ(), key+"=1")

	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("journal under restrictive umask: %v, %s", err, output)
	}
}

func checkJournalPermissions(t *testing.T, dir string) {
	t.Helper()

	store := lockStore(t, dir)

	run := frozenRun()
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{lockFile, activeFile} {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil || info.Mode() != fileMode {
			t.Fatalf("%s permissions: %v, %v", name, info, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	next := lockStore(t, dir)
	if _, err := next.Read(); err != nil {
		t.Fatal(err)
	}

	if err := next.Complete(run.TicketHash, "warning"); err != nil {
		t.Fatal(err)
	}

	if info, err := os.Stat(filepath.Join(dir, receiptFile)); err != nil || info.Mode() != fileMode {
		t.Fatalf("receipt permissions: %v, %v", info, err)
	}

	if done, warning, err := next.Completed(run.TicketHash); err != nil || !done || warning != "warning" {
		t.Fatalf("receipt unavailable: %t, %q, %v", done, warning, err)
	}
}

func TestIncompleteJournalLock(t *testing.T) {
	t.Parallel()

	// A concurrent creator could still hold this inode. Never chmod or
	// replace it when creation was interrupted before permissions were set.
	dir := t.TempDir()
	path := filepath.Join(dir, lockFile)

	if err := os.WriteFile(path, nil, 0); err != nil {
		t.Fatal(err)
	}

	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if store, err := Lock(dir); err == nil {
		t.Fatalf("acquired an incomplete lock, close error %v", store.Close())
	}

	if after, err := os.Stat(path); err != nil || !os.SameFile(before, after) || after.Mode() != before.Mode() {
		t.Fatalf("existing lock changed: %v, %v", after, err)
	}
}

func TestConcurrentFirstLock(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	type result struct {
		store *Store
		err   error
	}

	start := make(chan struct{})
	results := make(chan result, 8)

	for range cap(results) {
		go func() {
			<-start

			store, err := Lock(dir)
			results <- result{store, err}
		}()
	}

	close(start)

	winners := 0

	for range cap(results) {
		got := <-results
		if got.err == nil {
			winners++

			t.Cleanup(func() {
				if err := got.store.Close(); err != nil {
					t.Error(err)
				}
			})
		} else if !errors.Is(got.err, ErrBusy) {
			t.Error(got.err)
		}
	}

	if winners != 1 {
		t.Errorf("acquired %d first writer locks", winners)
	}
}

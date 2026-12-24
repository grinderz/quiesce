package journal

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func testID(name string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(name)))
}

func lockStore(t *testing.T, dir string) *Store {
	t.Helper()

	store, err := Lock(dir)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})

	return store
}

func TestStore(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "state")
	if _, err := Read(dir); !errors.Is(err, ErrIdle) {
		t.Errorf("missing state directory: %v", err)
	}

	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read created a directory: %v", err)
	}

	store := lockStore(t, dir)
	if _, err := store.Read(); !errors.Is(err, ErrIdle) {
		t.Errorf("empty state directory: %v", err)
	}

	run := frozenRun()
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	for name, mode := range map[string]os.FileMode{"": 0o700, activeFile: 0o600, lockFile: 0o600} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}

		if info.Mode().Perm() != mode {
			t.Errorf("%s permissions %o, want %o", name, info.Mode().Perm(), mode)
		}
	}

	if got, err := Read(dir); err != nil || !reflect.DeepEqual(got, run) {
		t.Errorf("snapshot while locked = %#v, %v, want %#v", got, err, run)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	next := lockStore(t, dir)
	if err := store.Complete(run.TicketHash, ""); !errors.Is(err, os.ErrClosed) {
		t.Errorf("completion after close: %v", err)
	}

	if err := store.Save(run); !errors.Is(err, os.ErrClosed) {
		t.Errorf("save after close: %v", err)
	}

	if _, err := store.Read(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("read after close: %v", err)
	}

	if got, err := next.Read(); err != nil || !reflect.DeepEqual(got, run) {
		t.Errorf("snapshot after reacquiring = %#v, %v, want %#v", got, err, run)
	}

	if err := next.Complete(run.TicketHash, ""); err != nil {
		t.Fatal(err)
	}

	if _, err := Read(dir); !errors.Is(err, ErrIdle) {
		t.Errorf("after completion: %v", err)
	}

	if _, err := Lock(dir); !errors.Is(err, ErrBusy) {
		t.Errorf("completion released lock: %v", err)
	}
}

func TestCloseWithInheritedDescriptor(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store := lockStore(t, dir)

	// Simulate the descriptor retained by a child between fork and exec.
	inherited, err := unix.Dup(store.lock)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := unix.Close(inherited); err != nil {
			t.Error(err)
		}
	})

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	lockStore(t, dir)
}

func TestWriterLockAcrossProcesses(t *testing.T) {
	t.Parallel()

	const key = "QUIESCE_TEST_LOCK_CHILD"
	if os.Getenv(key) == "1" {
		if _, err := Lock("."); !errors.Is(err, ErrBusy) {
			t.Fatalf("second writer received %v, want ErrBusy", err)
		}

		return
	}

	dir := t.TempDir()
	lockStore(t, dir)

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestWriterLockAcrossProcesses$")

	cmd.Dir = dir

	cmd.Env = append(os.Environ(), key+"=1")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("check competing process: %v, %s", err, output)
	}
}

func TestStoreRejectsMalformedJournal(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	run := frozenRun()

	data := recordBytes(t, run)

	run.Version++

	badVersion := recordBytes(t, run)

	valid := string(data)
	for _, text := range []string{
		"", "null", "{", valid + "{}", valid + "!", string(badVersion), `{"unexpected":1,` + valid[1:],
	} {
		if err := os.WriteFile(filepath.Join(dir, activeFile), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}

		if got, err := Read(dir); got != nil || err == nil || errors.Is(err, ErrIdle) {
			t.Errorf("bad journal %q: %#v, %v", text, got, err)
		}
	}
}

func TestStoreFailedSavePreservesPreviousRecord(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store := lockStore(t, dir)

	run := frozenRun()
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	bad := *run

	bad.StartedAt = time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, invalid := range []*Run{nil, {}, &bad} {
		if err := store.Save(invalid); err == nil {
			t.Error("invalid record saved")
		}
	}

	if got, err := Read(dir); err != nil || !reflect.DeepEqual(got, run) {
		t.Errorf("previous journal lost: %#v, %v", got, err)
	}

	if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
		t.Errorf("temporary files left behind: %v, %v", files, err)
	}
}

func TestStoreRejectsSymlinks(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	path := filepath.Join(dir, activeFile)
	if err := os.Symlink(filepath.Join(dir, "missing"), path); err != nil {
		t.Fatal(err)
	}

	if _, err := Read(dir); err == nil || errors.Is(err, ErrIdle) {
		t.Errorf("symlink treated as a valid state: %v", err)
	}

	store := lockStore(t, dir)
	if err := store.Save(frozenRun()); err == nil {
		t.Error("overwrote a symlink")
	}

	if err := store.Complete(testID("ticket"), ""); err == nil {
		t.Error("removed a symlink")
	}

	other := t.TempDir()
	if err := os.Symlink(path, filepath.Join(other, lockFile)); err != nil {
		t.Fatal(err)
	}

	if _, err := Lock(other); err == nil {
		t.Fatal("followed a symlink to acquire the lock")
	}
}

func TestAtomicReads(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store := lockStore(t, dir)

	run := frozenRun()
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	other := *run
	other.RunID = "next"
	other.Plan = "another"

	var group sync.WaitGroup
	group.Go(func() {
		for range 100 {
			if got, err := Read(dir); err != nil || (!reflect.DeepEqual(got, run) && !reflect.DeepEqual(got, &other)) {
				t.Errorf("incomplete record: %#v, %v", got, err)
				return
			}
		}
	})

	snapshots := []*Run{run, &other}
	for i := range 20 {
		if err := store.Save(snapshots[i%2]); err != nil {
			t.Error(err)
			break
		}
	}

	group.Wait()
}

func TestPrivateWriterAndReceipt(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.Chmod(dir, 0o770); err != nil {
		t.Fatal(err)
	}

	if _, err := Lock(dir); !errors.Is(err, errUnsafeDir) {
		t.Fatalf("shared writer directory: %v", err)
	}

	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	store := lockStore(t, dir)
	run := frozenRun()

	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	if err := store.Complete(run.TicketHash, "db changed"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.Read(); !errors.Is(err, ErrIdle) {
		t.Fatalf("run still active: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = lockStore(t, dir)
	if done, warning, err := store.Completed(run.TicketHash); err != nil || !done || warning != "db changed" {
		t.Fatalf("lost receipt after restart: %q, %v", warning, err)
	}

	if done, _, err := store.Completed(testID("other")); err != nil || done {
		t.Fatalf("wrong receipt matched: %v", err)
	}

	receipt := filepath.Join(dir, receiptFile)
	if info, err := os.Stat(receipt); err != nil || info.Mode() != fileMode {
		t.Fatalf("receipt permissions: %v, %v", info, err)
	}

	if err := os.WriteFile(receipt, []byte("{"), fileMode); err != nil {
		t.Fatal(err)
	}

	if done, _, err := store.Completed(run.TicketHash); err == nil || done {
		t.Fatal("corrupt receipt passed validation")
	}
}

func TestCleanReceipt(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store := lockStore(t, dir)
	run := frozenRun()

	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"", "not-a-fingerprint", strings.Repeat("A", 64)} {
		if err := store.Complete(key, ""); !errors.Is(err, errInvalid) {
			t.Errorf("accepted invalid key %q: %v", key, err)
		}
	}

	if got, err := store.Read(); err != nil || !reflect.DeepEqual(got, run) {
		t.Fatalf("invalid key discarded the active run: %v", err)
	}

	if err := store.Complete(run.TicketHash, ""); err != nil {
		t.Fatal(err)
	}

	if done, warning, err := store.Completed(run.TicketHash); err != nil || !done || warning != "" {
		t.Fatalf("clean receipt = %t, %q, %v", done, warning, err)
	}
}

func TestMalformedReceipt(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := lockStore(t, dir)
	key := testID("ticket")
	valid := `{"key":"` + key + `","warning":""}`

	for _, invalid := range []string{
		`"` + key + `"`, valid + valid, valid + "!", `{"extra":true,` + valid[1:],
		`{"warning":"missing key"}`, `{"key":"` + key + `"}`, `{"key":"` + key + `","warning":null}`,
		`{"key":"one","warning":""}`, `{"key":"` + strings.Repeat("A", 64) + `","warning":""}`,
		`{"key":"` + key + `","warning":"` + strings.Repeat("a", warningLimit+1) + `"}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, receiptFile), []byte(invalid), fileMode); err != nil {
			t.Fatal(err)
		}

		if done, _, err := store.Completed(key); done || !errors.Is(err, errInvalid) {
			t.Errorf("accepted corrupt receipt %.120s", invalid)
		}
	}
}

func TestLargeReceipt(t *testing.T) {
	t.Parallel()

	store := lockStore(t, t.TempDir())
	key := testID("ticket")

	// Each byte expands to a six-character JSON escape.
	warning := strings.Repeat("\x00", warningLimit)
	if err := store.Complete(key, warning); err != nil {
		t.Fatal(err)
	}

	if err := store.Complete(key, warning+"x"); !errors.Is(err, errInvalid) {
		t.Errorf("accepted oversized warning: %v", err)
	}

	if done, got, err := store.Completed(key); err != nil || !done || got != warning {
		t.Fatalf("cannot replay large receipt (%d bytes): %v", len(got), err)
	}
}

func TestReceiptReadLimit(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, receiptFile)
	store := lockStore(t, dir)

	// A corrupt file may have a complete JSON value before the limit.
	key := testID("ticket")
	valid := `{"key":"` + key + `","warning":""}`
	data := valid + strings.Repeat(" ", maxReceipt-len(valid)+1)

	if err := os.WriteFile(path, []byte(data), fileMode); err != nil {
		t.Fatal(err)
	}

	done, _, err := store.Completed(key)
	if done || !errors.Is(err, errInvalid) || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("accepted prefix of an oversized receipt: %v", err)
	}
}

func TestLockRemovesAbandonedTemporaryFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	token := "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	abandoned := []string{tempPrefix + token + tempSuffix, tempPrefix + strings.Repeat("7", 26) + tempSuffix}
	kept := []string{
		"notes.tmp", tempPrefix + token, ".active-config.tmp", ".journal-other.tmp",
		".active-" + token + tempSuffix, tempPrefix + token[1:] + tempSuffix, tempPrefix + token + "A" + tempSuffix,
		tempPrefix + strings.Repeat("0", 26) + tempSuffix,
	}

	for _, name := range append(slices.Clone(abandoned), kept...) {
		if err := os.WriteFile(filepath.Join(dir, name), nil, fileMode); err != nil {
			t.Fatal(err)
		}
	}

	subdir := tempPrefix + strings.Repeat("D", 26) + tempSuffix
	if err := os.Mkdir(filepath.Join(dir, subdir), dirMode); err != nil {
		t.Fatal(err)
	}

	link := tempPrefix + strings.Repeat("L", 26) + tempSuffix
	if err := os.Symlink("notes.tmp", filepath.Join(dir, link)); err != nil {
		t.Fatal(err)
	}

	lockStore(t, dir)

	for _, name := range abandoned {
		if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s survived: %v", name, err)
		}
	}

	for _, name := range append(kept, subdir, link) {
		if _, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s removed: %v", name, err)
		}
	}
}

func TestWriterLockDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		first := lockStore(t, dir)

		// Release just before the deadline, during the final sleep. A
		// writer waking at the deadline must not make one last attempt.
		time.AfterFunc(ProbeTolerance-time.Nanosecond, func() {
			if err := first.Close(); err != nil {
				t.Error(err)
			}
		})

		start := time.Now()

		if second, err := Lock(dir); !errors.Is(err, ErrBusy) {
			if second != nil {
				_ = second.Close()
			}

			t.Fatalf("writer acquired at the deadline, got %v", err)
		}

		if elapsed := time.Since(start); elapsed > ProbeTolerance {
			t.Fatalf("lock waited %v, limit %v", elapsed, ProbeTolerance)
		}
	})
}

// A status reader probes the writer lock with a brief shared lock. A writer
// that arrives during the probe must still acquire the journal.
func TestWriterToleratesStatusProbe(t *testing.T) {
	t.Parallel()
	synctest.Test(t, checkStatusProbe)
}

func checkStatusProbe(t *testing.T) {
	t.Helper()

	dir := t.TempDir()
	if err := lockStore(t, dir).Close(); err != nil {
		t.Fatal(err)
	}

	probe, err := unix.Open(filepath.Join(dir, lockFile), fileFlags|unix.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}

	if err := unix.Flock(probe, unix.LOCK_SH|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}

	time.AfterFunc(10*time.Millisecond, func() {
		if err := errors.Join(unix.Flock(probe, unix.LOCK_UN), unix.Close(probe)); err != nil {
			t.Error(err)
		}
	})

	store, err := Lock(dir)
	if err != nil {
		t.Fatalf("writer failed during a status probe: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

package journal

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	activeFile  = "active.json"
	receiptFile = "last-end.json"
	fileMode    = 0o600
	dirMode     = 0o700
	lockFile    = "journal.lock"
	tempPrefix  = ".journal-"
	tempSuffix  = ".tmp"
	tempIDLen   = 26
	maxReceipt  = 4 << 20
	dirFlags    = unix.O_DIRECTORY | unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fileFlags   = unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK
)

var (
	// Older versions used .active- for the same random base32 suffix.
	temporaryName = regexp.MustCompile(fmt.Sprintf(`^\.(journal|active)-[A-Z2-7]{%d}\.tmp$`, tempIDLen))
	errUnsafeDir  = errors.New("state directory must be owned by the daemon user and writable only by that user")
	ErrIdle       = errors.New("no active run")
	ErrBusy       = errors.New("journal is locked")
)

// Store owns the exclusive writer lock. Directory-relative operations keep
// the lock and the journal on the same directory even if its path moves.
type Store struct {
	mu   sync.Mutex
	dir  int
	lock int
	held bool
}

// Lock briefly retries contention so a status probe or a short writer
// does not cause an ordinary operation to fail.
func Lock(dir string) (*Store, error) {
	return openStore(dir, ProbeTolerance)
}

// TryLock attempts the exclusive lock exactly once. Manual settlement must
// not queue behind a worker that may still dispatch an outstanding intent.
func TryLock(dir string) (*Store, error) {
	return openStore(dir, 0)
}

// The lock file stays in place across runs so every writer locks the same inode.
func openStore(dir string, wait time.Duration) (*Store, error) {
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return nil, fmt.Errorf("create state directory: %w", err)
	}

	dirFD, err := unix.Open(dir, dirFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open state directory %q: %w", dir, err)
	}

	// This directory authorizes Docker operations during unattended recovery.
	var stat unix.Stat_t
	if err := unix.Fstat(dirFD, &stat); err != nil {
		return nil, fmt.Errorf("stat state directory: %w", errors.Join(err, unix.Close(dirFD)))
	}

	const sharedWrite = 0o022
	if int(stat.Uid) != os.Geteuid() || stat.Mode&sharedWrite != 0 {
		return nil, errors.Join(errUnsafeDir, unix.Close(dirFD))
	}

	lock, err := openWriterLock(dirFD)
	if err != nil {
		return nil, errors.Join(err, unix.Close(dirFD))
	}

	if err := lockExclusive(lock, wait); err != nil {
		return nil, fmt.Errorf("lock journal: %w", errors.Join(err, unix.Close(lock), unix.Close(dirFD)))
	}

	store := &Store{dir: dirFD, lock: lock, held: true}
	if err := store.removeTemporary(); err != nil {
		return nil, errors.Join(err, store.Close())
	}

	return store, nil
}

// ProbeTolerance bounds retries for Lock. The kernel reports the same
// contention error for a status reader and a competing writer.
const ProbeTolerance = 100 * time.Millisecond

func lockExclusive(lockFD int, wait time.Duration) error {
	const poll = 5 * time.Millisecond

	deadline := time.Now().Add(wait)

	for {
		err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return nil
		}

		if !errors.Is(err, unix.EWOULDBLOCK) {
			return fmt.Errorf("flock: %w", err)
		}

		if wait == 0 {
			return ErrBusy
		}

		time.Sleep(min(poll, time.Until(deadline)))

		if !time.Now().Before(deadline) {
			return ErrBusy
		}
	}
}

// Never repair or unlink an existing lock. Another writer may be between
// exclusive creation and chmod, or may already hold the same inode.
func openWriterLock(dir int) (int, error) {
	const flags = fileFlags | unix.O_RDWR

	lockFD, err := unix.Openat(dir, lockFile, flags|unix.O_CREAT|unix.O_EXCL, fileMode)
	created := err == nil

	if errors.Is(err, unix.EEXIST) {
		lockFD, err = unix.Openat(dir, lockFile, flags, 0)
	}

	if err != nil {
		return -1, fmt.Errorf("open journal lock: %w", err)
	}

	if err := ensurePrivateFile(lockFD, created); err != nil {
		return -1, fmt.Errorf("check journal lock: %w", errors.Join(err, unix.Close(lockFD)))
	}

	return lockFD, nil
}

// A restrictive umask can strip owner access even from a new 0600 file.
// Check the result before granting a lock or publishing a recovery record.
func ensurePrivateFile(fileFD int, created bool) error {
	if created {
		if err := unix.Fchmod(fileFD, fileMode); err != nil {
			return fmt.Errorf("set journal file permissions: %w", err)
		}
	}

	var stat unix.Stat_t
	if err := unix.Fstat(fileFD, &stat); err != nil {
		return fmt.Errorf("stat journal file: %w", err)
	}

	if stat.Mode != unix.S_IFREG|fileMode || stat.Nlink != 1 || int(stat.Uid) != os.Geteuid() {
		return fmt.Errorf("%w: expected a daemon-owned regular file with mode 0600", errInvalid)
	}

	return nil
}

// Close releases the lock, leaving the active record available for recovery.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.held {
		return nil
	}

	s.held = false

	// A concurrent fork may keep a copy of the descriptor until exec.
	// Unlock explicitly so Close makes the journal available immediately.
	unlockErr := unix.Flock(s.lock, unix.LOCK_UN)

	return errors.Join(unlockErr, unix.Close(s.lock), unix.Close(s.dir))
}

// Read opens one complete snapshot without creating or locking any files.
func Read(dir string) (*Run, error) {
	dirFD, err := unix.Open(dir, dirFlags, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrIdle
	}

	if err != nil {
		return nil, fmt.Errorf("open state directory %q: %w", dir, err)
	}

	run, err := read(dirFD)
	if closeErr := unix.Close(dirFD); closeErr != nil {
		return nil, fmt.Errorf("close state directory: %w", errors.Join(err, closeErr))
	}

	return run, err
}

func (s *Store) Read() (*Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.held {
		return nil, os.ErrClosed
	}

	return read(s.dir)
}

func read(dir int) (*Run, error) {
	fileFD, err := unix.Openat(dir, activeFile, fileFlags|unix.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrIdle
	}

	if err != nil {
		return nil, fmt.Errorf("open journal: %w", err)
	}

	file := os.NewFile(uintptr(fileFD), activeFile)

	run, err := decode(file)
	if err = errors.Join(err, file.Close()); err != nil {
		return nil, fmt.Errorf("read journal: %w", err)
	}

	return run, nil
}

func decode(file *os.File) (*Run, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat journal: %w", err)
	}

	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: expected a regular file", errInvalid)
	}

	var run Run

	if err := decodeRecord(file, &run); err != nil {
		return nil, err
	}

	if err := run.Validate(); err != nil {
		return nil, err
	}

	// Older active records can carry a longer warning than the receipt.
	// Normalize before returning the first end result or a status response.
	run.Warning = BoundWarning(run.Warning)

	return &run, nil
}

// Save publishes the new snapshot only after the temporary file is durable.
func (s *Store) Save(run *Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := run.Validate(); err != nil {
		return err
	}

	return s.publish(activeFile, run)
}

type receipt struct {
	Key     string `json:"key"`
	Warning string `json:"warning,omitempty"`
}

// Leave room for the key and JSON framing in a 64 KiB receipt.
const (
	WarningLimit  = 63 << 10
	WarningSuffix = "... (warning truncated)"
)

// BoundWarning keeps the original response and later retries consistent.
func BoundWarning(warning string) string {
	if len(warning) <= WarningLimit {
		return warning
	}

	end := WarningLimit - len(WarningSuffix)
	for end > 0 && !utf8.RuneStart(warning[end]) {
		end--
	}

	return warning[:end] + WarningSuffix
}

// Complete retains one fingerprint for a retried end, including when
// the daemon finished recovery without the hook client. The warning
// reaches a client whose first reply was lost.
func (s *Store) Complete(key, warning string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if key != "" {
		// Keep clean completions readable after a downgrade. Older readers
		// must reject a warning rather than acknowledge it as a clean backup.
		var value any = key
		if warning != "" {
			value = receipt{Key: key, Warning: BoundWarning(warning)}
		}

		if err := s.publish(receiptFile, value); err != nil {
			return err
		}
	}

	return s.clear()
}

func (s *Store) Clear() error { return s.Complete("", "") }

// Completed reports whether key matches the last receipt and returns its warning.
func (s *Store) Completed(key string) (bool, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkDestination(receiptFile); err != nil {
		return false, "", err
	}

	receiptFD, err := unix.Openat(s.dir, receiptFile, fileFlags|unix.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, "", nil
	}

	if err != nil {
		return false, "", fmt.Errorf("open completion receipt: %w", err)
	}

	f := os.NewFile(uintptr(receiptFD), receiptFile)

	// Older writers could exceed 64 KiB. Read up to the client's 4 MiB
	// response limit, then trim the warning for replay.
	data, err := io.ReadAll(io.LimitReader(f, maxReceipt+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return false, "", fmt.Errorf("read completion receipt: %w", err)
	}

	if len(data) > maxReceipt {
		return false, "", fmt.Errorf("%w: end receipt exceeds %d bytes", errInvalid, maxReceipt)
	}

	saved, ok := parseReceipt(data)
	if !ok {
		return false, "", fmt.Errorf("%w: invalid end receipt", errInvalid)
	}

	if saved.Key != key {
		return false, "", nil
	}

	return true, BoundWarning(saved.Warning), nil
}

func parseReceipt(data []byte) (receipt, bool) {
	var saved receipt

	// Earlier versions stored only the key as a JSON string.
	var dst any = &saved
	if bytes.HasPrefix(bytes.TrimSpace(data), []byte(`"`)) {
		dst = &saved.Key
	}

	if err := decodeRecord(bytes.NewReader(data), dst); err != nil || saved.Key == "" {
		return receipt{}, false
	}

	return saved, true
}

// A crash during publish can leave a temporary file behind. Only the lock
// holder publishes, so every remaining temporary file is abandoned.
func (s *Store) removeTemporary() error {
	dup, err := unix.FcntlInt(uintptr(s.dir), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("list state directory: %w", err)
	}

	listing := os.NewFile(uintptr(dup), "state directory")

	entries, err := listing.ReadDir(-1)
	if err = errors.Join(err, listing.Close()); err != nil {
		return fmt.Errorf("list state directory: %w", err)
	}

	removed := false

	for _, entry := range entries {
		name := entry.Name()
		if !temporaryName.MatchString(name) || !entry.Type().IsRegular() {
			continue
		}

		if err := unix.Unlinkat(s.dir, name, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove temporary journal: %w", err)
		}

		removed = true
	}

	if removed {
		return s.sync()
	}

	return nil
}

func (s *Store) publish(name string, value any) error {
	if err := s.checkDestination(name); err != nil {
		return err
	}

	// Keep the cleanup pattern valid if rand.Text starts returning more characters.
	tmp := tempPrefix + rand.Text()[:tempIDLen] + tempSuffix

	fileFD, err := unix.Openat(s.dir, tmp, fileFlags|unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, fileMode)
	if err != nil {
		return fmt.Errorf("create temporary journal: %w", err)
	}

	file := os.NewFile(uintptr(fileFD), tmp)

	if err = ensurePrivateFile(fileFD, true); err == nil {
		err = json.NewEncoder(file).Encode(value)
	}

	if err == nil {
		err = file.Sync()
	}

	if err = errors.Join(err, file.Close()); err == nil {
		err = unix.Renameat(s.dir, tmp, s.dir, name)
	}

	if err != nil {
		return fmt.Errorf("publish journal: %w", errors.Join(err, unix.Unlinkat(s.dir, tmp, 0)))
	}

	return s.sync()
}

func (s *Store) clear() error {
	if err := s.checkDestination(activeFile); err != nil {
		return err
	}

	if err := unix.Unlinkat(s.dir, activeFile, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove journal: %w", err)
	}

	return s.sync()
}

func (s *Store) checkDestination(name string) error {
	if !s.held {
		return os.ErrClosed
	}

	var stat unix.Stat_t

	err := unix.Fstatat(s.dir, name, &stat, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("stat journal: %w", err)
	}

	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%w: expected a regular file", errInvalid)
	}

	return nil
}

func (s *Store) sync() error {
	if err := unix.Fsync(s.dir); err != nil {
		return fmt.Errorf("sync state directory: %w", err)
	}

	return nil
}

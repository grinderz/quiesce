package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grinderz/quiesce/internal/config"
	"github.com/grinderz/quiesce/internal/coordinator"
	"github.com/grinderz/quiesce/internal/journal"
	"github.com/grinderz/quiesce/internal/plan"
)

// The fault matrix interrupts every runtime call of a hook pair in turn.
// Each fault models a distinct observation of the worker or of Docker:
// the request never left, it took effect and the worker died, the caller
// went away, or Docker answered with an error that proves nothing.
type faultKind int

const (
	crashBefore faultKind = iota
	crashAfter
	cancelBefore
	cancelAfter
	cancelAfterReply
	failBefore
	failAfter
	// failWrites makes every later journal write of this worker fail,
	// as on a full or read-only filesystem. Docker still answers.
	failWrites
	faultKindCount
)

func (kind faultKind) String() string {
	switch kind {
	case crashBefore:
		return "crash before"
	case crashAfter:
		return "crash after"
	case cancelBefore:
		return "cancel before"
	case cancelAfter:
		return "cancel after"
	case cancelAfterReply:
		return "cancel after reply"
	case failBefore:
		return "error before"
	case failAfter:
		return "error after"
	case failWrites:
		return "journal writes fail"
	case faultKindCount:
	}

	return fmt.Sprintf("fault %d", int(kind))
}

var (
	errInjected = errors.New("injected runtime failure")
	errPending  = errors.New("injected: outcome still unknown")
)

// faultEngine forwards to the fake engine and injects one fault at a
// chosen call. It also records any start that would be unsafe.
type faultEngine struct {
	*engine

	t      *testing.T
	cfg    *config.Config
	calls  int
	at     int
	kind   faultKind
	cancel context.CancelFunc
	unsafe []string

	// Each scheduled worker must hit exactly one injection. A second
	// fault is scheduled only on an observed call of the first retry.
	hits, retryCalls int
	repair           func()

	// Track which results reached this worker. An interrupted verification
	// must warn even if a later worker checks every target successfully.
	phase       string
	verified    map[string]bool
	wantWarning bool
	// warming counts the inspections a started healthy target needs
	// before its health check passes, as with a real database.
	warming map[string]int
}

func (f *faultEngine) Resolve(ctx context.Context, sel config.Selector) (plan.Snapshot, error) {
	var state plan.Snapshot

	err := f.call(func() error {
		var err error

		state, err = f.engine.Resolve(ctx, sel)

		return err
	})
	if err != nil {
		return plan.Snapshot{}, err
	}

	return state, nil
}

func (f *faultEngine) Inspect(ctx context.Context, id string) (plan.Snapshot, error) {
	var state plan.Snapshot

	err := f.call(func() error {
		if left := f.warming[id]; left > 0 {
			f.warming[id] = left - 1
			if left == 1 {
				f.states[id].Health = "healthy"
			}
		}

		var err error

		state, err = f.engine.Inspect(ctx, id)

		return err
	})
	if err != nil {
		return plan.Snapshot{}, err
	}

	if f.at >= 0 && f.kind == cancelAfterReply {
		if run, readErr := journal.Read(f.cfg.StateDir); readErr == nil && run.Phase == journal.Verifying {
			f.verified[id] = true
		}
	}

	return state, nil
}

func (f *faultEngine) Stop(ctx context.Context, id string, _ time.Duration) error {
	return f.call(func() error { return f.engine.Stop(ctx, id, 0) })
}

func (f *faultEngine) Start(ctx context.Context, id string) error {
	return f.call(func() error {
		f.checkStart(id)

		if err := f.engine.Start(ctx, id); err != nil {
			return err
		}

		if f.cfg.Targets[f.states[id].Name].Ready == "healthy" {
			f.states[id].Health = "starting"
			f.warming[id] = 2
		}

		return nil
	})
}

// AwaitSettled behaves like Docker without extra evidence: only the
// intended effect settles a request. A request that never arrived stays
// unknown until an operator confirms it.
func (f *faultEngine) AwaitSettled(_ context.Context, id, step string, _ journal.StartObservation) error {
	return f.call(func() error {
		state := f.states[id]
		if state == nil {
			return errUnavailable
		}

		want := "exited"
		if step == journal.Starting {
			want = "running"
		}

		if state.Status != want {
			return errPending
		}

		return nil
	})
}

func (f *faultEngine) call(apply func() error) error {
	n := f.calls
	f.calls++

	if n != f.at {
		return apply()
	}

	f.hits++

	run, err := journal.Read(f.cfg.StateDir)
	switch {
	case err == nil:
		f.phase = run.Phase
	case errors.Is(err, journal.ErrIdle):
		f.phase = ""
	default:
		f.t.Fatal(err)
	}

	switch f.kind {
	case crashBefore:
		panic(crashSignal{})
	case crashAfter:
		_ = apply()

		panic(crashSignal{})
	case cancelBefore:
		f.cancel()

		return context.Canceled
	case cancelAfter:
		_ = apply()

		f.cancel()

		return context.Canceled
	case cancelAfterReply:
		// The reply arrives, then the caller disconnects before the next call.
		err := apply()

		f.cancel()

		return err
	case failBefore:
		return errInjected
	case failAfter:
		_ = apply()

		return errInjected
	case failWrites:
		f.repair = blockJournalWrites(f.t, f.cfg.StateDir, run != nil)

		return apply()
	case faultKindCount:
	}

	panic(fmt.Sprintf("unknown %v", f.kind))
}

// Block both destinations, including a final receipt with no intervening
// active record write. Directories work even if the test can bypass chmod.
func blockJournalWrites(t *testing.T, dir string, active bool) func() {
	t.Helper()

	missing := []string{"last-end-v2.json"}

	var restore func()
	if active {
		restore = blockCheckpoint(t, dir)
	} else {
		missing = append(missing, "active.json")
	}

	for _, name := range missing {
		if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	return func() {
		t.Helper()

		for _, name := range missing {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
		}

		if restore != nil {
			restore()
		}
	}
}

// A dependent may start only after every prerequisite is ready, and a
// target that was stopped before the backup must never start.
func (f *faultEngine) checkStart(id string) {
	name := f.states[id].Name
	if name == "manual" {
		f.unsafe = append(f.unsafe, "started the previously stopped "+name)
	}

	for _, dep := range f.cfg.Targets[name].Requires {
		state := f.states[testID(dep)]
		if state.Status != "running" || f.cfg.Targets[dep].Ready == "healthy" && state.Health != "healthy" {
			f.unsafe = append(f.unsafe, fmt.Sprintf("started %s before %s was ready", name, dep))
		}
	}
}

var errCrashed = errors.New("simulated crash")

func catchCrash(fn func() error) (err error) {
	defer func() {
		if got := recover(); got != nil {
			if got != (crashSignal{}) {
				panic(got)
			}

			err = errCrashed
		}
	}()

	return fn()
}

func newFaultEngine(t *testing.T, faultAt int, kind faultKind) (*config.Config, *faultEngine, context.Context) {
	t.Helper()
	cfg, fake := scenario(t)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	return cfg, &faultEngine{
		t: t, engine: fake, cfg: cfg, at: faultAt, kind: kind, cancel: cancel,
		verified: map[string]bool{}, warming: map[string]int{},
	}, ctx
}

// Interrupt one worker, then restore its last durable state before the next
// worker reads it. Verify the injection did more than select a test name.
func (f *faultEngine) interrupt(fn func() error) error {
	f.t.Helper()
	clear(f.verified)

	hits := f.hits
	err := catchCrash(fn)

	if f.hits != hits+1 {
		f.t.Fatalf("missed %v at call %d, reached %d calls", f.kind, f.at, f.calls)
	}

	f.at = -1

	if f.kind == failWrites {
		f.repair()
		f.repair = nil

		// checkDestination rejects a directory before replacing the record.
		if err == nil || !strings.Contains(err.Error(), "expected a regular file") {
			f.t.Fatalf("write fault did not prevent publication: %v", err)
		}
	}

	// Only cancellation after receipt of the very last result leaves
	// verification complete. A failed publication also loses its result.
	complete := f.kind == cancelAfterReply && len(f.verified) == len(f.cfg.Targets)
	if f.phase == journal.Verifying && !complete {
		f.wantWarning = true
	}

	return err
}

func (f *faultEngine) checkHits(second *secondFault) {
	f.t.Helper()

	want := 1
	if second != nil {
		want++
	}

	if f.hits != want {
		f.t.Fatalf("injected %d faults, want %d", f.hits, want)
	}
}

// countCalls runs a clean hook pair and returns the number of runtime
// calls made by begin and by end.
func countCalls(t *testing.T) (int, int) {
	t.Helper()
	cfg, f, ctx := newFaultEngine(t, -1, crashBefore)
	manager := coordinator.Coordinator{Runtime: f}

	if _, err := manager.Begin(ctx, cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	begin := f.calls

	if err := manager.End(ctx, cfg.StateDir, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	return begin, f.calls - begin
}

// secondFault interrupts the first recovery worker as well.
type secondFault struct {
	offset int
	kind   faultKind
}

// finish plays the daemon and the operator after a fault. Each attempt
// uses a fresh worker. An operator confirms only an unresolved request.
func finish(t *testing.T, cfg *config.Config, f *faultEngine, end bool, second *secondFault) error {
	t.Helper()

	manager := coordinator.Coordinator{Runtime: f}

	for attempt := range 10 {
		var faulty *secondFault
		if attempt == 0 {
			faulty = second
		}

		before := f.calls
		err := recoverOnce(t, cfg, f, manager, end, faulty)

		if attempt == 0 {
			f.retryCalls = f.calls - before
		}

		run, readErr := journal.Read(cfg.StateDir)
		if errors.Is(readErr, journal.ErrIdle) {
			return err
		}

		if readErr != nil {
			t.Fatal(readErr)
		}

		if done, settlement := settlePending(t, cfg, manager, run); done {
			return settlement
		}
	}

	t.Fatal("recovery did not finish after repeated attempts")

	return nil
}

// recoverOnce runs one fresh worker, optionally with a fault of its own.
func recoverOnce(
	t *testing.T, cfg *config.Config, f *faultEngine, manager coordinator.Coordinator, end bool, fault *secondFault,
) error {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	attempt := func() error {
		if end {
			return manager.End(ctx, cfg.StateDir, "daily", testTicket)
		}

		return manager.Recover(ctx, cfg.StateDir)
	}
	if fault == nil {
		return attempt()
	}

	f.at, f.cancel, f.kind = f.calls+fault.offset, cancel, fault.kind

	return f.interrupt(attempt)
}

// settlePending confirms an unresolved request through the action
// reference from status, as the operator would.
func settlePending(t *testing.T, cfg *config.Config, manager coordinator.Coordinator, run *journal.Run) (bool, error) {
	t.Helper()

	ref := run.ActionRef()
	if ref == "" {
		return false, nil
	}

	settle := coordinator.Override{SettledAt: ref}

	err := manager.FinishWith(t.Context(), cfg.StateDir, run.RunID, settle)
	if err != nil && !errors.Is(err, coordinator.ErrInconsistent) {
		t.Logf("settlement: %v", err)

		return false, nil
	}

	return true, err
}

// checkRestored asserts the end state shared by every scenario.
func checkRestored(t *testing.T, cfg *config.Config, f *faultEngine) {
	t.Helper()
	idle(t, cfg.StateDir)

	for _, name := range []string{"db", "web", "other"} {
		if status := f.states[testID(name)].Status; status != "running" {
			t.Errorf("%s left %s", name, status)
		}
	}

	if status := f.states[testID("manual")].Status; status != "exited" {
		t.Errorf("manual left %s", status)
	}

	for _, problem := range f.unsafe {
		t.Error(problem)
	}
}

func TestFaultsDuringEnd(t *testing.T) {
	t.Parallel()

	var begin, end int

	synctest.Test(t, func(t *testing.T) { begin, end = countCalls(t) })

	for call := range end {
		for kind := range faultKindCount {
			t.Run(fmt.Sprintf("call %d %v", call, kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { checkEndFault(t, begin+call, kind, nil) })
			})
		}
	}
}

func checkEndFault(t *testing.T, faultAt int, kind faultKind, second *secondFault) int {
	t.Helper()
	cfg, f, ctx := newFaultEngine(t, faultAt, kind)
	manager := coordinator.Coordinator{Runtime: f}

	if _, err := manager.Begin(ctx, cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	result := f.interrupt(func() error { return manager.End(ctx, cfg.StateDir, "daily", testTicket) })

	return checkCompletion(t, f, result, true, second)
}

// Check the completion itself and the replay independently. If both lose
// the same mandatory warning, comparing them to each other would pass.
func checkCompletion(t *testing.T, f *faultEngine, result error, end bool, second *secondFault) int {
	t.Helper()

	if _, err := journal.Read(f.cfg.StateDir); !errors.Is(err, journal.ErrIdle) {
		result = finish(t, f.cfg, f, end, second)
	}

	f.checkHits(second)
	checkRestored(t, f.cfg, f)
	checkReceipt(t, f, result, f.wantWarning)

	return f.retryCalls
}

func checkReceipt(t *testing.T, f *faultEngine, result error, wantWarning bool) string {
	t.Helper()

	check := func(label string, err error) string {
		t.Helper()

		if warning, ok := errors.AsType[*coordinator.InconsistencyError](err); ok {
			if !wantWarning || warning.Warning == "" {
				t.Errorf("%s unexpected warning: %v", label, err)
			}

			return warning.Warning
		}

		if err != nil || wantWarning {
			t.Errorf("%s = %v, want warning %t", label, err, wantWarning)
		}

		return ""
	}

	first := check("completion", result)
	manager := coordinator.Coordinator{Runtime: f}

	replay := check("receipt", manager.End(t.Context(), f.cfg.StateDir, "daily", testTicket))
	if replay != first {
		t.Errorf("replayed warning %q, want %q", replay, first)
	}

	return first
}

func TestFaultsDuringBegin(t *testing.T) {
	t.Parallel()

	var begin int

	synctest.Test(t, func(t *testing.T) { begin, _ = countCalls(t) })

	for call := range begin {
		for kind := range faultKindCount {
			t.Run(fmt.Sprintf("call %d %v", call, kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { checkBeginFault(t, call, kind, nil) })
			})
		}
	}
}

func checkBeginFault(t *testing.T, faultAt int, kind faultKind, second *secondFault) int {
	t.Helper()
	cfg, f, ctx := newFaultEngine(t, faultAt, kind)
	manager := coordinator.Coordinator{Runtime: f}

	var granted bool

	err := f.interrupt(func() error {
		_, err := manager.Begin(ctx, cfg, "daily", testTicket)
		granted = err == nil

		return err
	})

	if granted {
		// A granted backup may read data only while every writer is stopped.
		for _, name := range []string{"db", "web", "other"} {
			if status := f.states[testID(name)].Status; status != "exited" {
				t.Fatalf("granted the backup while %s was %s", name, status)
			}
		}

		if err := finish(t, cfg, f, true, nil); err != nil {
			t.Errorf("end after a granted backup = %v", err)
		}
	} else if rollback := finish(t, cfg, f, false, second); rollback != nil {
		t.Errorf("rollback after %v = %v", err, rollback)
	}

	f.checkHits(second)
	checkRestored(t, cfg, f)

	return f.retryCalls
}

func TestEndAfterFailedBeginRollback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg, f, ctx := newFaultEngine(t, -1, failAfter)
		manager := coordinator.Coordinator{Runtime: f}

		// The stop took effect but failed to report success. The first
		// attempt to restore the database during rollback is refused.
		f.onStop = func(id string) error {
			if id == testID("db") {
				return errInjected
			}

			return nil
		}
		f.onStart = func(id string) error {
			if id == testID("db") {
				f.states[id].Status = "exited"

				return errPortTaken
			}

			return nil
		}

		id, err := manager.Begin(ctx, cfg, "daily", testTicket)
		if !errors.Is(err, errInjected) || !errors.Is(err, errPortTaken) {
			t.Fatalf("begin did not report both failures: %v", err)
		}

		run := readRun(t, cfg.StateDir)
		if run.RunID != id || run.Phase != journal.Resuming || !slices.Equal(run.Pending(), []string{"db", "web"}) {
			t.Fatalf("incomplete rollback: %+v, actions %v", run, f.actions)
		}

		f.onStart = nil
		next := coordinator.Coordinator{Runtime: f}
		before := len(f.actions)

		if err := next.End(ctx, cfg.StateDir, "daily", "wrong"); !errors.Is(err, coordinator.ErrTicket) ||
			len(f.actions) != before {
			t.Fatalf("wrong ticket: %v, actions %v", err, f.actions)
		}

		err = next.End(ctx, cfg.StateDir, "daily", testTicket)
		checkRestored(t, cfg, f)
		checkReceipt(t, f, err, false)

		if !slices.Equal(f.actions[before:], []string{"start " + testID("db"), "start " + testID("web")}) {
			t.Errorf("actions on end and replay: %v", f.actions[before:])
		}
	})
}

// The first fault can leave no active record, or a shorter recovery path.
// Measure a fresh recovery for this precise fault before scheduling a
// second interruption at up to the first six reachable calls.
func checkPairs(t *testing.T, name string, check func(*testing.T, *secondFault) int) {
	t.Helper()

	var calls int

	synctest.Test(t, func(t *testing.T) { calls = check(t, nil) })

	for offset := range min(6, calls) {
		for _, again := range append(doubleKinds(), crashBefore) {
			t.Run(fmt.Sprintf("%s then call %d %v", name, offset, again), func(t *testing.T) {
				t.Parallel()

				second := &secondFault{offset: offset, kind: again}

				synctest.Test(t, func(t *testing.T) { check(t, second) })
			})
		}
	}
}

func TestDoubleFaultsDuringEnd(t *testing.T) {
	t.Parallel()

	var begin, end int

	synctest.Test(t, func(t *testing.T) { begin, end = countCalls(t) })

	for call := range end {
		for _, kind := range doubleKinds() {
			checkPairs(t, fmt.Sprintf("call %d %v", call, kind), func(t *testing.T, second *secondFault) int {
				t.Helper()

				return checkEndFault(t, begin+call, kind, second)
			})
		}
	}
}

// Recovery after owner exit also inspects the owner. Measure that path
// separately so its final call stays covered as the plans evolve.
func ownerExitCalls(t *testing.T) int {
	t.Helper()

	var calls int

	synctest.Test(t, func(t *testing.T) {
		cfg, f, ctx := newFaultEngine(t, -1, crashBefore)
		manager := coordinator.Coordinator{Runtime: f}

		if _, err := manager.Begin(ctx, cfg, "daily", testTicket); err != nil {
			t.Fatal(err)
		}

		f.states[testID("backup")].Status = "exited"
		before := f.calls

		if err := manager.Recover(ctx, cfg.StateDir); err != nil {
			t.Fatal(err)
		}

		calls = f.calls - before
	})

	return calls
}

// TestFaultsAfterOwnerExit covers the daemon's own recovery. The backup
// owner exits without a hook, so the watch loop ends the backup.
func TestFaultsAfterOwnerExit(t *testing.T) {
	t.Parallel()

	for call := range ownerExitCalls(t) {
		for kind := range faultKindCount {
			t.Run(fmt.Sprintf("call %d %v", call, kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { checkOwnerExitFault(t, call, kind, nil) })
			})
		}
	}
}

func checkOwnerExitFault(t *testing.T, offset int, kind faultKind, second *secondFault) int {
	t.Helper()
	cfg, f, ctx := newFaultEngine(t, -1, kind)
	manager := coordinator.Coordinator{Runtime: f}

	if _, err := manager.Begin(ctx, cfg, "daily", testTicket); err != nil {
		t.Fatal(err)
	}

	f.states[testID("backup")].Status = "exited"
	f.at = f.calls + offset

	result := f.interrupt(func() error { return manager.Recover(ctx, cfg.StateDir) })

	return checkCompletion(t, f, result, false, second)
}

// The daemon saw the owner exit, but its context expired before the first
// consistency check. Losing this result would leave a live owner in charge
// again, while saving verifying too early would flag a clean snapshot.
func TestFaultsFromBackupEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg, f, ctx := newFaultEngine(t, -1, cancelAfterReply)
		manager := coordinator.Coordinator{Runtime: f}

		if _, err := manager.Begin(ctx, cfg, "daily", testTicket); err != nil {
			t.Fatal(err)
		}

		f.states[testID("backup")].Status = "exited"
		f.at = f.calls

		err := f.interrupt(func() error { return manager.Recover(ctx, cfg.StateDir) })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled owner check: %v", err)
		}

		run := readRun(t, cfg.StateDir)
		if run.Phase != journal.BackupEnded || run.Warning() != "" || len(f.actions) != 3 {
			t.Fatalf("phase %s, warning %q, actions %v", run.Phase, run.Warning(), f.actions)
		}

		// Another cancelled worker still cannot inspect a target.
		f.states[testID("backup")].Status = "running"

		if err := manager.Recover(ctx, cfg.StateDir); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled retry: %v", err)
		}

		if phase := readRun(t, cfg.StateDir).Phase; phase != journal.BackupEnded {
			t.Fatalf("cancelled retry changed phase to %s", phase)
		}

		checkCompletion(t, f, err, false, nil)
	})
}

// doubleKinds lose progress in the most distinct ways. Pairs of them cover
// a fault in the first worker followed by one in the recovering worker.
func doubleKinds() []faultKind { return []faultKind{crashAfter, cancelAfterReply, failWrites} }

func TestDoubleFaultsAfterOwnerExitAndBegin(t *testing.T) {
	t.Parallel()

	for call := range ownerExitCalls(t) {
		for _, kind := range doubleKinds() {
			checkPairs(
				t,
				fmt.Sprintf("owner exit call %d %v", call, kind),
				func(t *testing.T, second *secondFault) int {
					t.Helper()

					return checkOwnerExitFault(t, call, kind, second)
				},
			)
		}
	}

	var begin int

	synctest.Test(t, func(t *testing.T) { begin, _ = countCalls(t) })

	for call := range begin {
		for _, kind := range doubleKinds() {
			checkPairs(t, fmt.Sprintf("begin call %d %v", call, kind), func(t *testing.T, second *secondFault) int {
				t.Helper()

				return checkBeginFault(t, call, kind, second)
			})
		}
	}
}

// TestFaultsDuringRelease removes a target during the backup. Recovery
// then needs an operator release, which is interrupted at every call.
func TestFaultsDuringRelease(t *testing.T) {
	t.Parallel()

	var calls int

	synctest.Test(t, func(t *testing.T) {
		cfg, f, ctx := newFaultEngine(t, -1, crashBefore)
		runID := beginWithRemovedTarget(ctx, t, cfg, f)
		before := f.calls

		if err := releaseOther(ctx, cfg, f, runID); !errors.Is(err, coordinator.ErrInconsistent) {
			t.Fatalf("clean release = %v", err)
		}

		calls = f.calls - before
	})

	for call := range calls {
		for kind := range faultKindCount {
			t.Run(fmt.Sprintf("call %d %v", call, kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { checkReleaseFault(t, call, kind) })
			})
		}
	}
}

// beginWithRemovedTarget grants a backup, removes other while it runs and
// lets the hook end fail on the missing container.
func beginWithRemovedTarget(ctx context.Context, t *testing.T, cfg *config.Config, f *faultEngine) string {
	t.Helper()

	manager := coordinator.Coordinator{Runtime: f}

	runID, err := manager.Begin(ctx, cfg, "daily", testTicket)
	if err != nil {
		t.Fatal(err)
	}

	f.removed = map[string]bool{testID("other"): true}

	if err := manager.End(ctx, cfg.StateDir, "daily", testTicket); err == nil {
		t.Fatal("end succeeded without the removed target")
	}

	return runID
}

func releaseOther(ctx context.Context, cfg *config.Config, f *faultEngine, runID string) error {
	release := coordinator.Override{Release: []string{"other"}}

	return coordinator.Coordinator{Runtime: f}.FinishWith(ctx, cfg.StateDir, runID, release)
}

func checkReleaseFault(t *testing.T, offset int, kind faultKind) {
	t.Helper()
	cfg, f, ctx := newFaultEngine(t, -1, kind)
	runID := beginWithRemovedTarget(ctx, t, cfg, f)

	f.at = f.calls + offset
	result := f.interrupt(func() error { return releaseOther(ctx, cfg, f, runID) })
	f.checkHits(nil)

	// The operator repeats the release until recovery finishes.
	for range 10 {
		if _, err := journal.Read(cfg.StateDir); errors.Is(err, journal.ErrIdle) {
			break
		}

		result = releaseOther(t.Context(), cfg, f, runID)
		if result != nil && !errors.Is(result, coordinator.ErrInconsistent) {
			if run, readErr := journal.Read(cfg.StateDir); readErr == nil {
				if done, settlement := settlePending(t, cfg, coordinator.Coordinator{Runtime: f}, run); done {
					result = settlement
				}
			}
		}
	}

	idle(t, cfg.StateDir)

	for _, name := range []string{"db", "web"} {
		if status := f.states[testID(name)].Status; status != "running" {
			t.Errorf("%s left %s", name, status)
		}
	}

	if status := f.states[testID("manual")].Status; status != "exited" {
		t.Errorf("manual left %s", status)
	}

	for _, problem := range f.unsafe {
		t.Error(problem)
	}

	if warning := checkReceipt(t, f, result, true); !strings.Contains(warning, "other") {
		t.Errorf("release warning %q does not identify the missing target", warning)
	}
}

// A second interruption must not lose a release accepted after end.
// A fresh worker must leave that target alone without operator assistance.
func TestReleaseOnVerificationRetry(t *testing.T) {
	t.Parallel()

	for phase, result := range map[string]error{
		journal.BackupEnded: nil,
		journal.Verifying:   coordinator.ErrInconsistent,
	} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			cfg, fake := scenario(t)
			interruptRelease(t, cfg, fake, phase)

			fresh := coordinator.Coordinator{Runtime: fake}
			if err := fresh.Recover(t.Context(), cfg.StateDir); !errors.Is(err, result) {
				t.Fatalf("retry after %s: %v", phase, err)
			}

			idle(t, cfg.StateDir)

			if len(fake.actions) != 5 || fake.states[testID("other")].Status != "exited" {
				t.Fatalf("lost release after %s: %v", phase, fake.actions)
			}
		})
	}
}

func interruptRelease(t *testing.T, cfg *config.Config, fake *engine, phase string) {
	t.Helper()

	id := begin(t, cfg, fake)
	override := coordinator.Override{Release: []string{"other"}}

	if phase == journal.BackupEnded {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		manager := coordinator.Coordinator{Runtime: fake}
		if err := manager.End(ctx, cfg.StateDir, "daily", testTicket); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}

		if err := manager.FinishWith(ctx, cfg.StateDir, id, override); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted release: %v", err)
		}

		return
	}

	interruptVerification(t, fake, cfg.StateDir, "crash")
	probe := observedEngine{fake, func(string, plan.Snapshot) { panic(crashSignal{}) }}

	err := catchCrash(func() error {
		return coordinator.Coordinator{Runtime: probe}.FinishWith(t.Context(), cfg.StateDir, id, override)
	})
	if !errors.Is(err, errCrashed) {
		t.Fatalf("expected crash on first inspection: %v", err)
	}
}

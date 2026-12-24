package journal

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestWarningSummary(t *testing.T) {
	t.Parallel()

	run := frozenRun()
	if got := run.Warning(); got != "" {
		t.Fatalf("unexpected warning %q", got)
	}

	run.VerificationInterrupted = true
	if got := run.Warning(); got != "backup verification was interrupted" {
		t.Fatalf("interrupted check: %q", got)
	}

	run.Targets[0].Finding = Unverified
	run.Targets[1].Finding = Changed
	run.Targets[2].Finding = Unverified

	const want = "app changed during the backup; db, dump could not be verified"
	if got := run.Warning(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTruncatedWarningRetry(t *testing.T) {
	t.Parallel()

	run := frozenRun()
	run.Phase = Resuming
	run.Targets[0].Finding = Changed
	run.Targets[1].Finding = Changed
	run.Targets[1].Name = strings.Repeat("x", warningLimit)
	run.Targets[2].Finding = Unverified

	const want = "db changed during the backup" + warningSuffix
	if got := run.Warning(); got != want {
		t.Fatalf("truncation lost a complete finding: %.50q", got)
	}

	dir := t.TempDir()

	store := lockStore(t, dir)
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}

	reloaded, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}

	if reloaded.Warning() != want || reloaded.Targets[1].Finding != Changed ||
		reloaded.Targets[2].Finding != Unverified {
		t.Fatal("truncation changed the saved evidence or its summary")
	}
}

func TestWarningSeparatorAtLimit(t *testing.T) {
	t.Parallel()

	run := frozenRun()
	run.Targets[0].Finding = Changed
	run.Targets[1].Finding = Changed
	run.Targets[2].Finding = Unverified

	for extra := -2; extra < len(warningSuffix)+2; extra++ {
		length := warningLimit - len("db,  changed during the backup") - extra
		run.Targets[1].Name = strings.Repeat("€", length/3)
		warning := run.Warning()

		if !utf8.ValidString(warning) || len(warning) > warningLimit ||
			!strings.HasSuffix(warning, " changed during the backup"+warningSuffix) {
			t.Fatalf("invalid warning near limit: length %d for extra %d", len(warning), extra)
		}
	}
}

package coordinator

import (
	"strings"
	"testing"

	"github.com/grinderz/quiesce/internal/journal"
)

func TestWarningPromotion(t *testing.T) {
	t.Parallel()

	findings := parseWarnings("web changed during the backup; db, cache could not be verified")
	if findings.add("web", unverifiedNote) || findings.add("db", unverifiedNote) {
		t.Fatal("duplicate observation or weaker evidence changed the warning")
	}

	if !findings.add("db", changedNote) || findings.add("db", changedNote) {
		t.Fatal("expected a single promotion")
	}

	const want = "web, db changed during the backup; cache could not be verified"
	if got := findings.text(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTruncatedWarningRetry(t *testing.T) {
	t.Parallel()

	// A long list of unverified targets lost its trailing description.
	// Merging web must keep the original observation about db readable.
	prefix := "db changed during the backup; "
	previous := journal.BoundWarning(prefix + strings.Repeat("x, ", journal.WarningLimit))
	findings := parseWarnings(previous)
	findings.add("web", changedNote)
	got := findings.text()

	if !strings.HasPrefix(got, "db, web changed during the backup; ") || len(got) > journal.WarningLimit {
		t.Fatalf("unexpected warning length %d, prefix %.50q", len(got), got)
	}

	if strings.Count(got, journal.WarningSuffix) != 1 || parseWarnings(got).text() != got {
		t.Fatal("warning changed on replay")
	}
}

func TestLongWarningKeepsDescription(t *testing.T) {
	t.Parallel()

	findings := parseWarnings("db changed during the backup")
	findings.add("web", changedNote)
	findings.add(strings.Repeat("x", journal.WarningLimit), changedNote)

	const want = "db, web changed during the backup" + journal.WarningSuffix
	if got := findings.text(); got != want || parseWarnings(got).text() != want {
		t.Fatal("truncation lost a complete finding or changed it on replay")
	}
}

func TestWarningSeparatorAtLimit(t *testing.T) {
	t.Parallel()

	const prefix = "db, "
	for spare := range 7 {
		size := journal.WarningLimit - len(journal.WarningSuffix) - len(prefix) - len(changedNote) - spare
		group := prefix + strings.Repeat("x", size) + changedNote

		// Older writers could cut between the semicolon and the space.
		legacy := journal.BoundWarning(group + "; " + strings.Repeat("z", 20) + unverifiedNote)
		if got := parseWarnings(legacy); got.seen["db"] != changedNote {
			t.Errorf("lost previous finding with spare capacity %d", spare)
		}

		for _, tail := range []string{"old fragment", "€"} {
			found := parseWarnings(tail + journal.WarningSuffix)
			found.add("db", changedNote)
			found.add(strings.Repeat("x", size), changedNote)
			message := found.text()

			replay := parseWarnings(message)
			if replay.seen["db"] != changedNote || replay.text() != message || len(message) > journal.WarningLimit {
				t.Errorf("unstable warning with spare capacity %d for %q", spare, tail)
			}
		}
	}
}

func TestMultipleTruncatedFragments(t *testing.T) {
	t.Parallel()

	const ending = journal.WarningSuffix + "; db, w" + journal.WarningSuffix

	previous := strings.Repeat("x", journal.WarningLimit-len(ending)) + ending
	findings := parseWarnings(previous)
	findings.add("database", changedNote)
	findings.add("client", changedNote)

	got := findings.text()
	if len(got) > journal.WarningLimit || strings.Count(got, journal.WarningSuffix) != 1 ||
		parseWarnings(got).text() != got {
		t.Fatalf("multiple legacy fragments produced an unstable warning of %d bytes", len(got))
	}
}

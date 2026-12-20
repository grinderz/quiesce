package journal

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDuplicateJournalFields(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := lockStore(t, dir)
	run := sampleRun()
	run.Owner = &Owner{ContainerID: "owner", StartedAt: run.StartedAt}

	data, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}

	// Each second value would otherwise leave a valid but ambiguous journal.
	for _, tc := range []struct{ field, extra string }{
		{`"phase":`, `"phase":"resuming"`},
		{`"phase":`, `"Phase":"resuming"`},
		{`"phase":`, `"PHASE":"resuming"`},
		{`"phase":`, `"ph\u0061se":"resuming"`},
		{`"container_id":"owner"`, `"Container_ID":"other"`},
		{`"container_id":"id"`, `"container_\u0069d":"other"`},
		{`"step":`, `"STEP":"stopped"`},
		{`"step":`, `"start_failure_reported":true,"START_FAILURE_REPORTED":false`},
	} {
		text := strings.Replace(string(data), tc.field, tc.extra+","+tc.field, 1)
		if err := os.WriteFile(filepath.Join(dir, activeFile), []byte(text), fileMode); err != nil {
			t.Fatal(err)
		}

		if got, err := store.Read(); got != nil || !errors.Is(err, errInvalid) {
			t.Errorf("accepted duplicate journal field %s: %v", tc.extra, err)
		}
	}
}

func TestDuplicateReceiptFields(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := lockStore(t, dir)

	for _, text := range []string{
		`{"key":"other","key":"one"}`,
		`{"Key":"other","KEY":"one"}`,
		`{"key":"other","k\u0065y":"one"}`,
		`{"key":"one","warning":"db changed","Warning":""}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, receiptFile), []byte(text), fileMode); err != nil {
			t.Fatal(err)
		}

		if done, _, err := store.Completed("one"); done || !errors.Is(err, errInvalid) {
			t.Errorf("accepted ambiguous receipt %s: %v", text, err)
		}
	}
}

func TestLegacyJournalJSON(t *testing.T) {
	t.Parallel()

	// Older readers accept a single case variant, numeric nanoseconds and
	// missing optional fields. Two fields matching the same name are invalid.
	const data = `{"version":1,"run_id":"old","plan":"daily","Phase":"resuming",
		"started_at":"2026-01-02T03:04:05.123456789+03:00",
		"targets":[{"name":"db","container_id":"id","before":"running","step":"stopped",
		"ready":"running","ready_timeout":123456789,"stop_timeout":60000000000,"exit_codes":[0]}]}`

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, activeFile), []byte(data), fileMode); err != nil {
		t.Fatal(err)
	}

	run, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}

	want := time.Date(2026, time.January, 2, 0, 4, 5, 123456789, time.UTC)
	if run.Phase != Resuming || !run.StartedAt.Equal(want) || run.Targets[0].StopTimeout != time.Minute ||
		run.Targets[0].ReadyTimeout != 123456789*time.Nanosecond {
		t.Errorf("legacy journal decoded incorrectly: %+v", run)
	}

	if got, ok := parseReceipt([]byte(`{"Key":"one","WARNING":"db changed"}`)); !ok ||
		got.Key != "one" || got.Warning != "db changed" {
		t.Errorf("legacy receipt decoded incorrectly: %+v", got)
	}
}

package journal

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func recordBytes(tb testing.TB, run *Run) []byte {
	tb.Helper()

	var data bytes.Buffer
	if err := encodeRecord(&data, run); err != nil {
		tb.Fatal(err)
	}

	return data.Bytes()
}

func TestDuplicateJournalFields(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := lockStore(t, dir)
	run := frozenRun()

	data := recordBytes(t, run)

	// Each second value would otherwise leave a valid but ambiguous journal.
	for _, tc := range []struct{ field, extra string }{
		{`"phase":`, `"phase":"resuming"`},
		{`"phase":`, `"Phase":"resuming"`},
		{`"phase":`, `"ph\u0061se":"resuming"`},
		{`"container_id":"` + run.Owner.ContainerID + `"`, `"Container_ID":"` + testID("other") + `"`},
		{`"container_id":"` + run.Targets[0].ContainerID + `"`, `"container_\u0069d":"` + testID("other") + `"`},
		{`"step":`, `"STEP":"stopped"`},
		{`"step":`, `"start_failure_reported":true,"start_failure_reported":false`},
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

func TestUnknownFieldDiagnosis(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	for _, text := range []string{
		`{"version":2,"warning":"unexpected"}`,
		`{"version":1,"Version":2}`,
		`{"VERSION":2,"version":1}`,
		`{"version":1,"Vers\u0069on":null}`,
		`{"warning":"old","Version":1}`,
		`{"warning":"unexpected","version":1,"vers\u0069on":2}`,
		`{"warning":"unexpected","version":1`,
	} {
		if err := os.WriteFile(filepath.Join(dir, activeFile), []byte(text), fileMode); err != nil {
			t.Fatal(err)
		}

		got, err := Read(dir)
		if got != nil || !errors.Is(err, errInvalid) || !errors.Is(err, jsonv2.ErrUnknownName) {
			t.Errorf("expected the original schema error for %s, got %v", text, err)
		}
	}
}

func TestDuplicateReceiptFields(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := lockStore(t, dir)
	key := testID("ticket")
	other := testID("other")

	for _, text := range []string{
		`{"key":"` + other + `","key":"` + key + `","warning":""}`,
		`{"key":"` + other + `","k\u0065y":"` + key + `","warning":""}`,
		`{"key":"` + key + `","warning":"db changed","warning":""}`,
		`{"key":"` + key + `","warning":"db changed","Warning":""}`,
		`{"key":"` + key + `","Warning":""}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, receiptFile), []byte(text), fileMode); err != nil {
			t.Fatal(err)
		}

		if done, _, err := store.Completed(key); done || !errors.Is(err, errInvalid) {
			t.Errorf("accepted ambiguous receipt %s: %v", text, err)
		}
	}
}

func TestJournalFieldNames(t *testing.T) {
	t.Parallel()

	run := frozenRun()

	data := recordBytes(t, run)

	text := strings.Replace(string(data), `"phase":`, `"Phase":`, 1)

	var decoded Run
	if err := decodeRecord(strings.NewReader(text), &decoded); !errors.Is(err, errInvalid) {
		t.Errorf("accepted noncanonical field name: %v", err)
	}
}

func FuzzJournalRecord(f *testing.F) {
	seed := recordBytes(f, frozenRun())
	f.Add(seed)
	f.Add(seed[:len(seed)-1])
	f.Add(bytes.Replace(seed, []byte(`"phase":`), []byte(`"phase":"resuming","phase":`), 1))
	f.Add([]byte(`{"phase":"preparing","ph\u0061se":"resuming"}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		var run Run
		if err := decodeRecord(bytes.NewReader(data), &run); err != nil {
			if !errors.Is(err, errInvalid) {
				t.Fatalf("unclassified decode failure: %v", err)
			}

			return
		}

		// IsValid rejects trailing data, invalid UTF-8 and duplicate names.
		if !jsontext.Value(data).IsValid() {
			t.Fatal("accepted malformed or ambiguous JSON")
		}

		if run.Validate() != nil {
			return
		}

		// A record accepted for recovery must survive the next durable write.
		encoded := recordBytes(t, &run)

		var saved Run
		if err := decodeRecord(bytes.NewReader(encoded), &saved); err != nil {
			t.Fatal(err)
		}

		if err := saved.Validate(); err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(recordBytes(t, &saved), encoded) {
			t.Fatal("unstable journal encoding")
		}
	})
}

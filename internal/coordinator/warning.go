package coordinator

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/grinderz/quiesce/internal/journal"
)

const (
	changedNote    = " changed during the backup"
	unverifiedNote = " could not be verified"
)

// Keep insertion order for diagnostics. A repeated inspection of the same
// target needs only a map lookup unless it supplies stronger evidence.
type warnings struct {
	seen                map[string]string
	changed, unverified []string
	other               []string
	truncated           bool
}

func parseWarnings(previous string) *warnings {
	found := &warnings{seen: make(map[string]string)}

	for part := range strings.SplitSeq(previous, "; ") {
		// Earlier versions could leave multiple truncated fragments.
		if tail, ok := strings.CutSuffix(part, journal.WarningSuffix); ok {
			// A byte limit could also cut through the "; " separator.
			part, found.truncated = strings.TrimSuffix(tail, ";"), true
		}

		var note string

		switch {
		case strings.HasSuffix(part, changedNote):
			note = changedNote
		case strings.HasSuffix(part, unverifiedNote):
			note = unverifiedNote
		default:
			if part != "" {
				found.other = append(found.other, part)
			}

			continue
		}

		for name := range strings.SplitSeq(strings.TrimSuffix(part, note), ", ") {
			found.add(name, note)
		}
	}

	return found
}

func (w *warnings) add(name, note string) bool {
	if old := w.seen[name]; old == note || old == changedNote {
		return false
	}

	w.seen[name] = note
	if note == changedNote {
		w.changed = append(w.changed, name)
	} else {
		w.unverified = append(w.unverified, name)
	}

	return true
}

func (w *warnings) text() string {
	w.unverified = slices.DeleteFunc(w.unverified, func(name string) bool {
		return w.seen[name] == changedNote
	})

	// Keep unrecognized text behind complete findings. A truncated legacy
	// tail must never displace a known change when verification repeats.
	var message strings.Builder

	tail := w.truncated || len(w.other) != 0
	if !writeGroup(&message, w.changed, changedNote, tail || len(w.unverified) != 0) ||
		!writeGroup(&message, w.unverified, unverifiedNote, tail) {
		return message.String() + journal.WarningSuffix
	}

	for _, part := range w.other {
		if message.Len() > 0 {
			// Keep the separator together with the first complete rune.
			// A dangling semicolon hides the preceding group's description.
			_, width := utf8.DecodeRuneInString(part)
			if message.Len()+len("; ")+width+len(journal.WarningSuffix) > journal.WarningLimit {
				// A previous fragment may itself exceed the remaining space.
				return journal.BoundWarning(message.String() + journal.WarningSuffix)
			}

			message.WriteString("; ")
		}

		message.WriteString(part)
	}

	if w.truncated {
		message.WriteString(journal.WarningSuffix)
	}

	return journal.BoundWarning(message.String())
}

// Shorten a group only between whole names. Keep the description intact
// so another pass can parse the group and recognize the same targets.
func writeGroup(message *strings.Builder, names []string, note string, more bool) bool {
	if len(names) == 0 {
		return true
	}

	prefix := ""
	if message.Len() != 0 {
		prefix = "; "
	}

	list := strings.Join(names, ", ")
	budget := journal.WarningLimit - message.Len() - len(prefix) - len(note)

	if more || len(list) > budget {
		budget -= len(journal.WarningSuffix)
	}

	complete := len(list) <= budget
	if !complete {
		if budget < 1 {
			return false
		}

		end := strings.LastIndexByte(list[:budget+1], ',')
		if end < 1 {
			return false
		}

		list = list[:end]
	}

	message.WriteString(prefix)
	message.WriteString(list)
	message.WriteString(note)

	return complete
}

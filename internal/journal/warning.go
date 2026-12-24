package journal

import "strings"

// Finding records the strongest evidence observed for one target across
// verification attempts. A successful retry cannot erase an earlier change.
type Finding string

const (
	Changed    Finding = "changed"
	Unverified Finding = "unverified"
)

// Warning formats the durable findings in plan order. Only the displayed
// text and the completion receipt are bounded. Recovery uses the findings.
func (run *Run) Warning() string {
	var changed, unverified []string

	for i := range run.Targets {
		target := &run.Targets[i]
		switch target.Finding {
		case Changed:
			changed = append(changed, target.Name)
		case Unverified:
			unverified = append(unverified, target.Name)
		}
	}

	if run.VerificationInterrupted && len(changed) == 0 && len(unverified) == 0 {
		return "backup verification was interrupted"
	}

	var message strings.Builder

	if !writeGroup(&message, changed, " changed during the backup", len(unverified) != 0) ||
		!writeGroup(&message, unverified, " could not be verified", false) {
		return message.String() + warningSuffix
	}

	return message.String()
}

// Shorten a group only between whole names so its description stays intact.
func writeGroup(message *strings.Builder, names []string, note string, more bool) bool {
	if len(names) == 0 {
		return true
	}

	prefix := ""
	if message.Len() != 0 {
		prefix = "; "
	}

	list := strings.Join(names, ", ")
	budget := warningLimit - message.Len() - len(prefix) - len(note)

	if more || len(list) > budget {
		budget -= len(warningSuffix)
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

package control

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

const (
	beginPrefix   = "/v1/begin/"
	endPrefix     = "/v1/end/"
	ticketHeader  = "Quiesce-Ticket"
	warningHeader = "Quiesce-Accept-Warning"
)

var (
	ticketPattern = regexp.MustCompile(`^[A-Z2-7]{26}$`)
	ErrRejected   = errors.New("backup not started, check the plan, status and daemon log")
	// ErrInconsistent follows an acknowledged end. Services were restored,
	// but a target changed while the backup could read its data.
	ErrInconsistent = errors.New("services resumed, but the backup may be inconsistent")
	errTicket       = errors.New("invalid ticket")
)

type hookReply struct {
	RunID   string `json:"run_id,omitempty"`
	Ended   bool   `json:"ended,omitempty"`
	Warning string `json:"warning,omitempty"`
}

// IsEndWarning recognizes an acknowledged end only if cleanup also succeeded.
func IsEndWarning(err error) bool {
	return errors.Is(err, ErrInconsistent) && !hasMultipleCauses(err)
}

// Both the daemon and the client join close errors with the result. A join
// with just the warning is fine. A second cause needs ordinary error handling.
func hasMultipleCauses(err error) bool {
	for err != nil {
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			causes := joined.Unwrap()
			if len(causes) != 1 {
				return true
			}

			err = causes[0]
		} else {
			err = errors.Unwrap(err)
		}
	}

	return false
}

// NewTicket encodes 128 random bits as exactly 26 unpadded base32 characters.
// The v1 protocol fixes this length, while rand.Text may grow in future Go versions.
func NewTicket() string {
	var secret [16]byte
	rand.Read(secret[:])

	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(secret[:])
}

// ValidTicket also accepts older rand.Text tickets with any base32 final character.
func ValidTicket(ticket string) bool { return ticketPattern.MatchString(ticket) }

func (c Client) Begin(ctx context.Context, plan, ticket string) (string, error) {
	if !ValidTicket(ticket) {
		return "", errTicket
	}

	var result hookReply
	if err := c.request(ctx, beginPrefix+url.PathEscape(plan), ticket, &result); err != nil {
		return "", err
	}

	if result.RunID == "" || result.Ended || result.Warning != "" || strings.Contains(result.RunID, ticket) {
		return "", errResponse
	}

	return result.RunID, nil
}

func (c Client) End(ctx context.Context, plan, ticket string) error {
	if !ValidTicket(ticket) {
		return errTicket
	}

	var result hookReply
	if err := c.request(ctx, endPrefix+url.PathEscape(plan), ticket, &result); err != nil {
		return err
	}

	if !result.Ended || result.RunID != "" || strings.Contains(result.Warning, ticket) {
		return errResponse
	}

	if result.Warning != "" {
		return fmt.Errorf("%w: %s", ErrInconsistent, result.Warning)
	}

	return nil
}

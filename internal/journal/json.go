package journal

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Use nanoseconds for timeouts and preserve nil dependency lists.
func encodeRecord(out io.Writer, value any) error {
	err := jsonv2.MarshalWrite(out, value, json.FormatDurationAsNano(true), jsonv2.FormatNilSliceAsNull(true))
	if err != nil {
		return fmt.Errorf("encode journal: %w", err)
	}

	return nil
}

// Reject unknown names, including case variants. JSON v2 also rejects
// duplicate keys, including alternate escapes for the same name.
func decodeRecord(in io.Reader, dst any) error {
	err := jsonv2.UnmarshalRead(in, dst, json.FormatDurationAsNano(true), jsonv2.RejectUnknownMembers(true))
	if err != nil {
		return fmt.Errorf("%w: %w", errInvalid, err)
	}

	return nil
}

// An older schema can fail strict decoding before we reach its version
// (e.g. a 0.1.0 warning). Only use a second pass to explain the rejection.
func diagnoseRunError(record io.Reader, err error) error {
	if !errors.Is(err, jsonv2.ErrUnknownName) {
		return err
	}

	var fields map[string]jsontext.Value
	if jsonv2.UnmarshalRead(record, &fields) != nil {
		return err
	}

	// A case variant alongside "version" makes upgrade advice ambiguous.
	for name := range fields {
		if name != "version" && strings.EqualFold(name, "version") {
			return err
		}
	}

	var version int
	if jsonv2.Unmarshal(fields["version"], &version) == nil && version > 0 && version != Version {
		return unsupportedVersion(version)
	}

	return err
}

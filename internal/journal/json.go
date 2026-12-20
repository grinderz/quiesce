package journal

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
)

// Keep the writer's numeric durations and legacy field matching. The v2
// decoder rejects duplicate fields even when their case or escaping differs.
func decodeRecord(in io.Reader, dst any) error {
	err := jsonv2.UnmarshalRead(in, dst, json.DefaultOptionsV1(),
		jsontext.AllowDuplicateNames(false), jsonv2.RejectUnknownMembers(true))
	if err != nil {
		return fmt.Errorf("%w: %w", errInvalid, err)
	}

	return nil
}

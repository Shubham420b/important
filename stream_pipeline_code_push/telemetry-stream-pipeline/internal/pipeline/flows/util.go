package flows

import (
	"bytes"

	gojson "github.com/goccy/go-json"
)

// bytesReader is a tiny helper used by the parsers to feed a []byte
// into a json.Decoder without an allocation churn at hot-path call
// sites. (bytes.NewReader returns a value type; the helper makes
// call sites read more uniformly.)
func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }

// marshalJSON wraps goccy/go-json so the rest of the package doesn't
// need to import it directly. Used by the dhcp-vsi normalizer.
func marshalJSON(v any) ([]byte, error) { return gojson.Marshal(v) }

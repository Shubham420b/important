// Package radius is the freeradius dictionary parser + attribute
// decoder.
//
// Pipeline use: the notification + topology flows decode the
// `aaa_radius_attributes` array on UE events into
// {attr_name, attr_decoded_value, vendor} so the downstream UI can
// show human-readable AAA details, and so we can extract the VLAN
// from the Tunnel-Private-Group-ID attribute (alerts use this for
// the AAA → infra binding).
//
// The freeradius dictionary files live at internal/domain/client/
// radius/dict/ and are embedded into the Go binary at build time.
// Loading happens once at process start via the package-level Default
// dictionary. The dictionary is read-only after init, so concurrent
// reads are safe.
package radius

import (
	"embed"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/netip"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed dict
var dictFS embed.FS

// Dictionary is the parsed freeradius attribute table. Once loaded,
// reads do not mutate so the struct is safe to share across goroutines.
type Dictionary struct {
	// attributes: attribute_id (string) → (name, type)
	attributes map[string]attrSpec
	// vendors: vendor_name → attribute_id (string) → (name, type)
	vendors map[string]map[string]attrSpec
	// vendorIDs: numeric vendor id → vendor_name
	vendorIDs map[int]string
	// valueMappings: attr_name → integer_value → human readable label
	valueMappings map[string]map[int64]string
	// loaded files (string set) — guards against $INCLUDE cycles.
	loaded map[string]struct{}
}

type attrSpec struct {
	Name     string
	DataType string
}

// DecodedAttr is the result of decoding one attribute. Vendor is
// empty for non-vendor-specific attributes.
type DecodedAttr struct {
	Name   string
	Value  string // string form ready for JSON insertion
	Vendor string
}

// Default is the package-level dictionary lazily initialized from
// the embedded dict files. Callers should use Default(); construction
// from a different filesystem is exposed via Load() for tests.
var (
	defaultOnce sync.Once
	defaultDict *Dictionary
	defaultErr  error
)

// LoadDefault returns the singleton dictionary. Errors from the
// initial load are sticky — once a process fails to load the
// dictionary, every subsequent caller sees the same error. The
// notification flow falls back to "Unknown" attribute names on error
// rather than failing the message.
func LoadDefault() (*Dictionary, error) {
	defaultOnce.Do(func() {
		defaultDict, defaultErr = Load(dictFS, "dict")
	})
	return defaultDict, defaultErr
}

// Load parses the dictionary tree starting at rootPath in fsys. The
// entry file is "<rootPath>/dictionary"; $INCLUDE directives resolve
// relative to it.
func Load(fsys fs.FS, rootPath string) (*Dictionary, error) {
	d := &Dictionary{
		attributes:    map[string]attrSpec{},
		vendors:       map[string]map[string]attrSpec{},
		vendorIDs:     map[int]string{},
		valueMappings: map[string]map[int64]string{},
		loaded:        map[string]struct{}{},
	}
	entry := path.Join(rootPath, "dictionary")
	if err := d.loadFile(fsys, entry); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *Dictionary) loadFile(fsys fs.FS, p string) error {
	if _, ok := d.loaded[p]; ok {
		return nil
	}
	d.loaded[p] = struct{}{}

	body, err := fs.ReadFile(fsys, p)
	if err != nil {
		// Warn-and-continue on missing $INCLUDE: don't error the
		// whole parse.
		return nil
	}

	dir := path.Dir(p)
	currentVendor := ""

	for _, raw := range strings.Split(string(body), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		switch parts[0] {
		case "$INCLUDE":
			if len(parts) > 1 {
				included := path.Join(dir, parts[1])
				_ = d.loadFile(fsys, included) // ignore missing-file errors
			}
		case "BEGIN-VENDOR":
			if len(parts) > 1 {
				currentVendor = parts[1]
				if _, ok := d.vendors[currentVendor]; !ok {
					d.vendors[currentVendor] = map[string]attrSpec{}
				}
			}
		case "END-VENDOR":
			if len(parts) > 1 && parts[1] == currentVendor {
				currentVendor = ""
			}
		case "VENDOR":
			if len(parts) >= 3 {
				vid, err := strconv.Atoi(parts[2])
				if err == nil {
					d.vendorIDs[vid] = parts[1]
				}
			}
		case "ATTRIBUTE":
			if len(parts) >= 4 {
				name, attrID, dt := parts[1], parts[2], parts[3]
				spec := attrSpec{Name: name, DataType: dt}
				if currentVendor != "" {
					d.vendors[currentVendor][attrID] = spec
				} else {
					d.attributes[attrID] = spec
				}
			}
		case "VALUE":
			if len(parts) >= 4 {
				attrName, label, val := parts[1], parts[2], parts[3]
				v, err := parseIntFlexible(val)
				if err != nil {
					continue
				}
				if _, ok := d.valueMappings[attrName]; !ok {
					d.valueMappings[attrName] = map[int64]string{}
				}
				d.valueMappings[attrName][v] = label
			}
		}
	}
	return nil
}

// parseIntFlexible accepts either decimal or "0x..." hex.
func parseIntFlexible(s string) (int64, error) {
	if strings.HasPrefix(strings.ToLower(s), "0x") {
		v, err := strconv.ParseInt(s[2:], 16, 64)
		return v, err
	}
	return strconv.ParseInt(s, 10, 64)
}

// AttributeLength returns len(unhex(value)) + 2; on hex-decode failure
// returns UTF-8 byte length of the original string. Returns 0 for
// empty.
func AttributeLength(hexValue string) int {
	if hexValue == "" {
		return 0
	}
	if len(hexValue)%2 != 0 {
		return len([]byte(hexValue))
	}
	b, err := hex.DecodeString(hexValue)
	if err != nil {
		return len([]byte(hexValue))
	}
	return len(b) + 2
}

// ParseAttribute decodes a single (attr_id, attr_len, hex_value)
// triple into (name, decoded_value, vendor).
//
// The attr_len argument is unused here (it's persisted to the
// downstream JSON but not read during parsing). Kept in the
// signature for API parity with callers.
func (d *Dictionary) ParseAttribute(attrID int, attrLen int, hexValue string) DecodedAttr {
	_ = attrLen
	raw, err := hex.DecodeString(hexValue)
	if err != nil {
		// Fallback: encode the source as UTF-8 and treat as raw
		// bytes. Effectively a double-encode that round-trips
		// printable ASCII unchanged.
		raw = []byte(hexValue)
	}

	// Vendor-specific attribute (id=26).
	var vendorName, attrName, dataType string
	if attrID == 26 && len(raw) >= 6 {
		vid := int(binary.BigEndian.Uint32(raw[:4]))
		vendorName = d.vendorIDs[vid]
		if vendorName == "" {
			vendorName = fmt.Sprintf("Vendor-%d", vid)
		}
		subAttrID := raw[4]
		raw = raw[6:]
		if vmap, ok := d.vendors[vendorName]; ok {
			if spec, ok := vmap[strconv.Itoa(int(subAttrID))]; ok {
				attrName, dataType = spec.Name, spec.DataType
			}
		}
		if attrName == "" {
			attrName = fmt.Sprintf("Unknown-Vendor-Attr-%d", subAttrID)
		}
	} else {
		spec, ok := d.attributes[strconv.Itoa(attrID)]
		if ok {
			attrName, dataType = spec.Name, spec.DataType
		} else {
			attrName = fmt.Sprintf("Unknown (%d)", attrID)
		}
	}

	if attrName == "" {
		return DecodedAttr{
			Name:   fmt.Sprintf("Unknown (%d)", attrID),
			Value:  hex.EncodeToString(raw),
			Vendor: vendorName,
		}
	}

	value := decodeValue(d, attrName, dataType, raw)
	return DecodedAttr{Name: attrName, Value: value, Vendor: vendorName}
}

// decodeValue translates raw bytes per the freeradius data type
// (integer/ipaddr/date/string/octets).
func decodeValue(d *Dictionary, attrName, dataType string, raw []byte) string {
	switch dataType {
	case "integer":
		v := bigEndianInt(raw)
		if vmap, ok := d.valueMappings[attrName]; ok {
			if label, ok := vmap[v]; ok {
				return label
			}
		}
		return strconv.FormatInt(v, 10)

	case "ipaddr":
		if len(raw) == 4 {
			addr, _ := netip.AddrFromSlice(raw)
			return addr.String()
		}
		return hex.EncodeToString(raw)

	case "date":
		if len(raw) == 4 {
			ts := int64(binary.BigEndian.Uint32(raw))
			return time.Unix(ts, 0).UTC().Format("2006-01-02 15:04:05 UTC")
		}
		return hex.EncodeToString(raw)

	case "string":
		s := string(raw)
		if isPrintableASCII(s) {
			return s
		}
		return hex.EncodeToString(raw)

	case "octets":
		return hex.EncodeToString(raw)
	}

	return hex.EncodeToString(raw)
}

// bigEndianInt reads up to 8 bytes big-endian into an int64. The
// freeradius integer type is documented as 32-bit, but vendor
// attributes occasionally use shorter widths.
func bigEndianInt(b []byte) int64 {
	var v int64
	for _, x := range b {
		v = (v << 8) | int64(x)
	}
	return v
}

// isPrintableASCII reports whether every byte in s is printable ASCII.
func isPrintableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 32 || c > 126 {
			return false
		}
	}
	return true
}

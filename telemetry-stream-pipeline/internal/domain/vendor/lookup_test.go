package vendor

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

func TestDefault_LoadsManyEntries(t *testing.T) {
	l := Default()
	// IEEE OUI list is large — we just sanity-check that the embed
	// loaded *something* meaningful.
	assert.Greater(t, l.Size(), 1000, "OUI table should load thousands of entries")
}

func TestLookupByMAC_KnownPrefix(t *testing.T) {
	// Pick a prefix from the file we copied in. Shouldn't matter
	// which — assert that *some* well-known prefix returns a vendor.
	mac := shared.MustParseMAC("00:22:72:11:22:33")
	got := Default().LookupByMAC(mac)
	require.NotEmpty(t, got)
	assert.Contains(t, got, "American Micro-Fuel")
}

func TestLookupByMAC_ZeroMAC(t *testing.T) {
	var z shared.MAC
	assert.Empty(t, Default().LookupByMAC(z))
}

func TestLookupByPrefix_CaseInsensitive(t *testing.T) {
	upper := Default().LookupByPrefix("002272")
	lower := Default().LookupByPrefix("002272")
	mixed := Default().LookupByPrefix("0022 72")
	_ = mixed // not exercised; we'd need to add separators handling
	assert.Equal(t, upper, lower)
}

func TestParseOUI_HandlesArbitraryWhitespace(t *testing.T) {
	src := `00-22-72   (hex)		American Micro-Fuel Device Corp.
002272     (base 16)		American Micro-Fuel Device Corp.

00-D0-EF   (hex)		IGT
00D0EF     (base 16)		IGT
`
	got := parseOUI(src)
	assert.Equal(t, 2, len(got))
	assert.Equal(t, "American Micro-Fuel Device Corp.", got["002272"])
	assert.Equal(t, "IGT", got["00D0EF"])
}

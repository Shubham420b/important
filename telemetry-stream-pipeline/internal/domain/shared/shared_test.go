package shared

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseMAC_AcceptedFormats(t *testing.T) {
	cases := []string{
		"aa:bb:cc:dd:ee:ff",
		"AA:BB:CC:DD:EE:FF",
		"aa-bb-cc-dd-ee-ff",
		"AA-BB-CC-DD-EE-FF",
		"aa.bb.cc.dd.ee.ff",
		"aabbccddeeff",
		"AABBCCDDEEFF",
	}
	for _, s := range cases {
		t.Run(s, func(t *testing.T) {
			m, err := ParseMAC(s)
			require.NoError(t, err)
			assert.Equal(t, "aabbccddeeff", m.String())
			assert.Equal(t, "AABBCC", m.OUIPrefix())
		})
	}
}

func TestParseMAC_Rejected(t *testing.T) {
	cases := []string{
		"",
		"GGHHIIJJKKLL",
		"aabbcc",
		"aabbccddeeff00",
		"00:11",
		"hello world",
	}
	for _, s := range cases {
		t.Run(s, func(t *testing.T) {
			_, err := ParseMAC(s)
			assert.Error(t, err)
		})
	}
}

func TestMAC_ZeroAndEqual(t *testing.T) {
	var z MAC
	assert.True(t, z.IsZero())
	assert.Empty(t, z.OUIPrefix())

	a := MustParseMAC("aa:bb:cc:dd:ee:ff")
	b := MustParseMAC("AA-BB-CC-DD-EE-FF")
	assert.True(t, a.Equal(b))
}

func TestMAC_OutputFormats(t *testing.T) {
	m := MustParseMAC("aabbccddeeff")
	assert.Equal(t, "aabbccddeeff", m.String())
	assert.Equal(t, "aa:bb:cc:dd:ee:ff", m.ColonForm())
	assert.Equal(t, "aa-bb-cc-dd-ee-ff", m.DashForm())
	assert.Equal(t, "AABBCC", m.OUIPrefix())

	var z MAC
	assert.Empty(t, z.ColonForm())
	assert.Empty(t, z.DashForm())
}

func TestParseEpoch_Magnitudes(t *testing.T) {
	cases := []struct {
		in   any
		want time.Time
	}{
		// Microseconds
		{int64(1_700_000_000_000_000), time.Unix(1_700_000_000, 0).UTC()},
		// Milliseconds
		{int64(1_700_000_000_000), time.Unix(1_700_000_000, 0).UTC()},
		// Seconds (int)
		{int64(1_700_000_000), time.Unix(1_700_000_000, 0).UTC()},
		// Seconds via string
		{"1700000000", time.Unix(1_700_000_000, 0).UTC()},
		// Float seconds
		{float64(1_700_000_000), time.Unix(1_700_000_000, 0).UTC()},
	}
	for _, tc := range cases {
		got, err := ParseEpoch(tc.in)
		require.NoError(t, err, "%v", tc.in)
		assert.Equal(t, tc.want.Unix(), got.Unix(), "%v", tc.in)
	}
}

func TestParseEpoch_Rejects(t *testing.T) {
	cases := []any{nil, "", "not-a-number", int64(-1)}
	for _, v := range cases {
		_, err := ParseEpoch(v)
		assert.Error(t, err, "%v", v)
	}
}

func TestParseEpoch_PreservesMicroseconds(t *testing.T) {
	got, err := ParseEpoch(int64(1_700_000_000_123_456))
	require.NoError(t, err)
	assert.Equal(t, 123_456_000, got.Nanosecond())
}

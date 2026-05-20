package alerts

// CatalogEntry describes one alert rule's static metadata. Display
// strings carry placeholders that the rules.go evaluator substitutes
// at write time.
type CatalogEntry struct {
	Code            Code
	DisplayName     string
	DescriptionTmpl string
	DefaultSeverity Severity
}

// Catalog enumerates every alert this flow can fire. Defined as a
// slice so iteration order is stable for documentation tools.
var Catalog = []CatalogEntry{
	{
		Code:            CodeCPU,
		DisplayName:     "High CPU Utilization",
		DescriptionTmpl: "CPU utilization is above 75% on {device_serial}",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeMemory,
		DisplayName:     "High Memory Utilization",
		DescriptionTmpl: "Memory utilization is above 75% on {device_serial}",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeSpeed,
		DisplayName:     "Uplink Speed Degraded",
		DescriptionTmpl: "Uplink speed dropped below 1Gbps on {device_serial}",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeAAANoResponse,
		DisplayName:     "AAA Server Unreachable",
		DescriptionTmpl: "AAA server {aaa_server}:{aaa_port} not responding",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeAAASlowResponse,
		DisplayName:     "AAA Server Slow",
		DescriptionTmpl: "AAA server {aaa_server}:{aaa_port} RTT {aaa_rtt_avg}ms (> 250ms)",
		DefaultSeverity: SeverityMinor,
	},
	{
		Code:            CodeDNSUnreachable,
		DisplayName:     "DNS Unreachable",
		DescriptionTmpl: "DNS server {ip_address} not responding",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeTempThrottling,
		DisplayName:     "Temperature Throttling",
		DescriptionTmpl: "Temperature above throttling threshold on {device_serial}",
		DefaultSeverity: SeverityMajor,
	},
	{
		Code:            CodeTempDanger,
		DisplayName:     "Temperature Critical",
		DescriptionTmpl: "Temperature in danger zone on {device_serial}",
		DefaultSeverity: SeverityCritical,
	},
	{
		Code:            CodeTimestampDrift,
		DisplayName:     "Clock not synced",
		DescriptionTmpl: "The clock is not synced with the NTP server on {device_serial}",
		DefaultSeverity: SeverityMajor,
	},
}

// catalogByCode is computed once at init for quick lookups.
var catalogByCode = func() map[Code]CatalogEntry {
	m := make(map[Code]CatalogEntry, len(Catalog))
	for _, e := range Catalog {
		m[e.Code] = e
	}
	return m
}()

// Lookup returns the catalog entry for code. Returns the zero entry
// when unknown — callers should treat absence as a programming error,
// since every Code constant is registered.
func Lookup(code Code) CatalogEntry {
	return catalogByCode[code]
}

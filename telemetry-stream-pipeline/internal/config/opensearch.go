package config

import (
	"errors"
	"strings"
	"time"
)

// OpenSearch configuration. Loaded eagerly so config errors fail at
// startup, not under load.
type OpenSearch struct {
	Hosts    []string // OPENSEARCH_HOSTS (comma-separated)
	Username string
	Password string

	// Indices used by the state flow.
	IndexRealtime    string
	IndexOrgLevel    string
	IndexVenueLevel  string
	IndexCombined    string

	// Bulk indexer tuning
	BulkSize     int
	BulkTimeout  time.Duration
	WorkerCount  int

	// Enabled gates whether the OpenSearch client is constructed at all.
	// Default true; set OPENSEARCH_ENABLED=false to skip wiring.
	Enabled bool
}

func loadOpenSearch() (OpenSearch, error) {
	var o OpenSearch
	var errs []error

	en, err := optionalBool("OPENSEARCH_ENABLED", false)
	if err != nil {
		errs = append(errs, err)
	}
	o.Enabled = en

	hostsRaw := optionalString("OPENSEARCH_HOSTS", "")
	if hostsRaw != "" {
		parts := strings.Split(hostsRaw, ",")
		o.Hosts = make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				o.Hosts = append(o.Hosts, p)
			}
		}
	}

	o.Username = optionalString("OPENSEARCH_USERNAME", "")
	o.Password = optionalString("OPENSEARCH_PASSWORD", "")

	o.IndexRealtime = optionalString("OPENSEARCH_INDEX_REALTIME", "telemetry_realtime")
	o.IndexOrgLevel = optionalString("OPENSEARCH_INDEX_ORG", "telemetry_org_level")
	o.IndexVenueLevel = optionalString("OPENSEARCH_INDEX_VENUE", "telemetry_venue_level")
	o.IndexCombined = optionalString("OPENSEARCH_INDEX_COMBINED", "telemetry_combined")

	if v, err := optionalInt("OPENSEARCH_BULK_SIZE", 500); err != nil {
		errs = append(errs, err)
	} else {
		o.BulkSize = v
	}
	if v, err := optionalDuration("OPENSEARCH_BULK_TIMEOUT", 2*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		o.BulkTimeout = v
	}
	if v, err := optionalInt("OPENSEARCH_WORKERS", 4); err != nil {
		errs = append(errs, err)
	} else {
		o.WorkerCount = v
	}

	return o, errors.Join(errs...)
}

func (o OpenSearch) Validate() error {
	if !o.Enabled {
		return nil
	}
	if len(o.Hosts) == 0 {
		return errors.New("opensearch: OPENSEARCH_HOSTS required when OPENSEARCH_ENABLED=true")
	}
	return nil
}

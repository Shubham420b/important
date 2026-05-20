package alerts

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/catalog"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// NotificationService is the inbound-from-notification path of the
// alerts service — distinct from Service (which owns the state-flow
// alarm state machine). Provides ProcessAlert / ProcessAlertAck
// entrypoints.
//
// Sub-handlers by alert type:
//
//	N0 → alarm raise + standard ack
//	N1 → ticket raise + standard ack
//	N2 → firmware notification raise + N2 ack
//	N3 → webhook-only (no DB write)
//
// The state-flow Service's existing Raise / Acknowledge methods are
// NOT reused — those are scoped to the per-message alarm state
// machine and use a different SQL shape (single-row, no affected_*
// arrays).
type NotificationService struct {
	store    NotificationStore
	webhook  WebhookSink
	pushSink PushSink
}

// NotificationStore is the persistence contract for the notification
// alerts path. Implementation in internal/infra/db/store/alerts_notification.go.
type NotificationStore interface {
	// PrevAlertStatus runs the SELECT alert_status FROM alerts ...
	// query. is_ticket==true switches the WHERE to alert_id; false
	// switches to infra_id.
	PrevAlertStatus(ctx context.Context, id int64, alertCode string, isTicket bool) (string, bool, error)

	// LookupTicketByAlertID returns whether an open active ticket
	// already exists for alert_id. Used by N1 dedup.
	LookupTicketByAlertID(ctx context.Context, alertID int64) (bool, error)

	// InsertAlertN0 performs the N0 raise INSERT. Returns the
	// inserted row's id and the raw RETURNING tuple via InsertedAlert.
	InsertAlertN0(ctx context.Context, p AlertN0Row) (InsertedAlert, error)

	// InsertAlertN1 performs the N1 raise INSERT.
	InsertAlertN1(ctx context.Context, p AlertN1Row) error

	// LookupAlertByOrg is the N2 update path: SELECT * FROM alerts
	// WHERE alert_id AND org_id.
	LookupAlertByOrg(ctx context.Context, alertID int64, orgID shared.OrgID) (ExistingAlert, bool, error)

	// InsertAlertN2 performs the N2 raise INSERT.
	InsertAlertN2(ctx context.Context, p AlertN2Row) error

	// UpdateAlertN2 updates an existing N2 alert.
	UpdateAlertN2(ctx context.Context, p AlertN2UpdateParams) error

	// AckAlertsExceptOrgs is the N2 ack-others path. Returns the
	// ack'd rows so the closed_alerts insert + DELETE FROM alerts
	// cycle can run.
	AckAlertsExceptOrgs(ctx context.Context, alertID int64, orgIDs []shared.OrgID, ts time.Time) ([]ExistingAlert, error)

	// AckAlertsAllOrgs is the N2 ack-all path.
	AckAlertsAllOrgs(ctx context.Context, alertID int64, ts time.Time) ([]ExistingAlert, error)

	// AckAlertN2 acknowledges an N2 alert via dynamic builder; returns
	// the rows that were marked acknowledged.
	AckAlertN2(ctx context.Context, p AckN2Params) ([]ExistingAlert, error)

	// AckAlertStandard is used by both N0 and N1 acks.
	AckAlertStandard(ctx context.Context, p AckStandardParams) ([]ExistingAlert, error)

	// MoveAcksToClosed inserts rows into closed_alerts + DELETEs from
	// alerts inside one tx. Caller passes the rows returned from
	// AckAlerts* above.
	MoveAcksToClosed(ctx context.Context, rows []ExistingAlert) error

	// LookupInfraDisplayName is used by venue_alr_9 description
	// rendering.
	LookupInfraDisplayName(ctx context.Context, infraItemID int64) (string, bool, error)
}

// WebhookSink is what NotificationService uses to publish webhooks.
// Same contract as events.WebhookSink.
type WebhookSink interface {
	Send(ctx context.Context, orgID int64, webhookJSON []byte, eventType string) error
}

// PushSink is the FCM push contract. Re-declared so the alerts
// package doesn't import transport/delivery directly.
type PushSink interface {
	SendForAlert(ctx context.Context, p PushAlertPayload) error
}

// PushAlertPayload bundles the fields the FCM encoder needs.
type PushAlertPayload struct {
	DeviceSerial string
	OrgID        int64
	OrgName      string
	VenueID      int64
	VenueName    string
	InfraID      int64
	InfraName    string
	Code         string
	Impact       int
	Timestamp    time.Time
	IPAddress    string
	AAAServer    string
}

// NewNotificationService validates and constructs.
func NewNotificationService(store NotificationStore, webhook WebhookSink, push PushSink) (*NotificationService, error) {
	if store == nil {
		return nil, errors.New("alerts: notification store required")
	}
	// webhook + push may be nil in tests.
	return &NotificationService{store: store, webhook: webhook, pushSink: push}, nil
}

// Inputs is the bundle ProcessAlert gathers before dispatching to
// the per-type handlers.
type Inputs struct {
	// AlertType is the lowercase prefix from payload.alert_type
	// (e.g. "n0", "n1", "n2", "n3").
	AlertType string

	// Category is "alert" (raise) or "alert_ack" (acknowledge) — set
	// by the notification consumer based on the message envelope.
	Category string

	// AlertCode is the catalog code (alr_1 .. alr_15 or venue_alr_*).
	AlertCode string

	// PayloadTimestamp is the formatted timestamp string that lives
	// in webhook envelopes AND in alerts.created_at / updated_at.
	PayloadTimestamp time.Time

	// Payload is the decoded normalized payload (post-normalize_payload).
	// Carries every other inbound field via Payload.
	Payload map[string]any

	// InfraContext is non-zero when device_serial is present; used
	// for org_type / enabled gating + webhook enrichment.
	InfraContext infrastructure.Context

	// VenueMetadata is read from venue_service for the N0 raise
	// path's venue.state == 4 gate.
	VenueState int
}

// AlertN0Row is the bundle InsertAlertN0 binds. The 15-column order
// matches the INSERT statement.
type AlertN0Row struct {
	OrgID            shared.OrgID
	VenueID          shared.VenueID
	AlertType        string // "alarm"
	Description      string // empty in N0 — kept as string for column parity
	CreatedAt        time.Time
	UpdatedAt        time.Time
	AlertImpact      int
	AlertCode        string
	AffectedEntities []byte // JSONB
	AffectedVenues  []byte // empty {} when not provided
	AffectedInfras  []byte // empty {} when not provided
	InfraID          shared.InfraID
	DisplayName      string
	MetadataPayload  []byte // JSONB — payload.payload from inbound
	AlertStatus      string // "open" | "silent"
}

// AlertN1Row holds the 16 columns of an N1 INSERT.
type AlertN1Row struct {
	OrgID            shared.OrgID
	VenueID          shared.VenueID
	AlertID          int64 // the inbound alert_id; preserved as-is
	AlertType        string
	Description      string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	AlertImpact      int
	AlertCode        string // "alr_11"
	AffectedEntities []byte
	AffectedVenues   any // []int64 or []byte for `{}`
	AffectedInfras   any
	InfraID          shared.InfraID // 0 when entity_type != 2
	DisplayName      string
	MetadataPayload  []byte // {"description": <description>}
	AlertStatus      string
}

// AlertN2Row holds the columns of an N2 INSERT.
type AlertN2Row struct {
	OrgID            shared.OrgID
	VenueID          shared.VenueID
	AlertID          int64
	AlertType        string // "notification"
	Description      string // None
	CreatedAt        time.Time
	UpdatedAt        time.Time
	AlertImpact      int
	AlertCode        string // "alr_10"
	AffectedEntities []byte // [{org_obj}] JSON
	AffectedVenues   []int64
	AffectedInfras   []int64
	InfraID          shared.InfraID
	DisplayName      string
	MetadataPayload  []byte
	AlertStatus      string
}

// AlertN2UpdateParams holds the columns updated for an existing N2 alert.
type AlertN2UpdateParams struct {
	UpdatedAt        time.Time
	AffectedEntities []byte
	AffectedVenues   []int64
	AffectedInfras   []int64
	MetadataPayload  []byte
	AlertType        string
	AlertID          int64
	OrgID            shared.OrgID
}

// ExistingAlert is the row returned by LookupAlertByOrg / Ack* methods.
// The 20-column field order matches the SELECT used by the store.
type ExistingAlert struct {
	IngestionTimestamp time.Time
	ID                 int64
	OrgID              shared.OrgID
	VenueID            shared.VenueID
	AlertType          string
	Description        string
	CreatedAt          time.Time
	UpdatedAt          time.Time
	AlertStatus        string
	AlertID            int64
	Auth0ID            string
	AffectedEntities   []byte
	AffectedVenues     []int64
	AffectedInfras     []int64
	AlertImpact        int
	AlertCode          string
	InfraID            shared.InfraID
	DisplayName        string
	IsActive           bool
	MetadataPayload    []byte
}

// InsertedAlert is what InsertAlertN0 returns — same fields as
// ExistingAlert (the RETURNING * carries the row back) plus a
// boolean to indicate whether anything was inserted.
type InsertedAlert struct {
	ExistingAlert
	Inserted bool
}

// AckN2Params bundles the dynamic ack-builder inputs.
type AckN2Params struct {
	AlertID    int64
	AlertType  string
	OrgID      shared.OrgID // 0 when ack-by-alert-id only
	VenueID    shared.VenueID
	InfraID    shared.InfraID
	UpdatedAt  time.Time
	MoveToClosed bool // when true the caller will call MoveAcksToClosed
}

// AckStandardParams holds the inputs for the standard (N0/N1) ack path.
type AckStandardParams struct {
	UpdatedAt   time.Time
	AlertID     int64 // for N1
	AlertType   string
	AlertCode   string
	AlertStatus string // "acknowledge" | "silent_acknowledge"
	InfraID     shared.InfraID // for N0
	IsN1        bool
}

// ProcessAlert dispatches by alert_type.
func (s *NotificationService) ProcessAlert(ctx context.Context, in Inputs) error {
	switch strings.ToLower(in.AlertType) {
	case "n0":
		return s.handleN0Raise(ctx, in)
	case "n1":
		return s.handleN1Raise(ctx, in)
	case "n2":
		return s.handleN2Raise(ctx, in)
	case "n3":
		return s.handleN3Webhook(ctx, in)
	}
	return nil
}

// ProcessAlertAck dispatches the acknowledge path.
func (s *NotificationService) ProcessAlertAck(ctx context.Context, in Inputs) error {
	switch strings.ToLower(in.AlertType) {
	case "n2":
		return s.handleN2Ack(ctx, in)
	case "n0", "n1":
		return s.handleStandardAck(ctx, in)
	case "n3":
		return s.handleN3Webhook(ctx, in)
	}
	return nil
}

// ----------------------------------------------------------------
// N0 — alarm raise
// ----------------------------------------------------------------

func (s *NotificationService) handleN0Raise(ctx context.Context, in Inputs) error {
	orgID := getInt64(in.Payload, "org_id")
	if orgID == 0 {
		return nil // log and return.
	}
	if in.VenueState != 4 {
		// Not-live venues skip alert insertion entirely.
		return nil
	}

	impact := impactLevel(getString(in.Payload, "impact"))
	status := determineAlertStatus("n0", 0, int(in.InfraContext.Infra.OrgTypeID), in.InfraContext.Infra.Enabled)

	affectedEntities, _ := gojson.Marshal([]map[string]any{
		{
			"infra_id":       getInt64(in.Payload, "infra_id"),
			"infra_name":     getString(in.Payload, "infra_name"),
			"infra_category": in.Payload["infra_category"],
		},
	})

	metadataPayload, _ := gojson.Marshal(getMap(in.Payload, "payload"))

	row := AlertN0Row{
		OrgID:            shared.OrgID(orgID),
		VenueID:          shared.VenueID(getInt64(in.Payload, "venue_id")),
		AlertType:        catalog.AlertTypeName("n0"),
		CreatedAt:        in.PayloadTimestamp,
		UpdatedAt:        in.PayloadTimestamp,
		AlertImpact:      impact,
		AlertCode:        in.AlertCode,
		AffectedEntities: affectedEntities,
		AffectedVenues:   []byte("{}"),
		AffectedInfras:   []byte("{}"),
		InfraID:          shared.InfraID(getInt64(in.Payload, "infra_id")),
		DisplayName:      getString(in.Payload, "display_name"),
		MetadataPayload:  metadataPayload,
		AlertStatus:      status,
	}

	// Even disabled / virtual warehouse infra still get alr_1
	// inserted; everything else is suppressed.
	infraEnabled := in.InfraContext.Infra.Enabled
	orgTypeID := int(in.InfraContext.Infra.OrgTypeID)
	if !infraEnabled || orgTypeID == 4 {
		if in.AlertCode != "alr_1" {
			return nil
		}
	}

	inserted, err := s.store.InsertAlertN0(ctx, row)
	if err != nil {
		return fmt.Errorf("alerts: n0 insert: %w", err)
	}

	if inserted.Inserted {
		s.fireN0Webhook(ctx, in, inserted.ExistingAlert)
	}
	// Push fires regardless of whether the row was inserted — the
	// push notification is dispatched outside the inserted_rows guard.
	s.fireAlertPushNotification(ctx, in, impact)
	return nil
}

// ----------------------------------------------------------------
// N1 — ticket raise (with entity-type branching)
// ----------------------------------------------------------------

func (s *NotificationService) handleN1Raise(ctx context.Context, in Inputs) error {
	orgID := getInt64(in.Payload, "org_id")
	if orgID == 0 {
		return errors.New("alerts: n1 missing org_id")
	}

	alertID := getInt64(in.Payload, "alert_id")

	exists, err := s.store.LookupTicketByAlertID(ctx, alertID)
	if err != nil {
		return fmt.Errorf("alerts: n1 dedup lookup: %w", err)
	}
	if exists {
		// Skip when an open active ticket already exists for this
		// alert_id.
		return nil
	}

	entityType := int(getInt64(in.Payload, "entity_type"))
	entityID := getInt64(in.Payload, "entity_id")
	entityName := getString(in.Payload, "entity_name")
	entityCategory := "AP"
	if int(getInt64(in.Payload, "entity_category")) == 2 {
		entityCategory = "Switch"
	}

	var affectedEntities []byte
	var affectedVenues, affectedInfras any = []byte("{}"), []byte("{}")
	var infraIDToStore shared.InfraID

	switch entityType {
	case 2: // Infrastructure
		affectedEntities, _ = gojson.Marshal([]map[string]any{
			{
				"infra_id":       entityID,
				"infra_name":     entityName,
				"infra_category": strings.ToLower(entityCategory),
			},
		})
		affectedInfras = []int64{entityID}
		infraIDToStore = shared.InfraID(entityID)

	case 1: // Venue
		affectedEntities, _ = gojson.Marshal([]map[string]any{
			{"venue_id": entityID, "venue_name": entityName},
		})
		affectedVenues = []int64{entityID}

	case 0: // Organization
		affectedEntities, _ = gojson.Marshal([]map[string]any{
			{
				"org_id":      entityID,
				"org_name":    entityName,
				"org_type_id": getInt64(in.Payload, "org_type_id"),
			},
		})

	default:
		affectedEntities = []byte("[{}]")
	}

	impact := impactLevel(getString(in.Payload, "impact"))
	status := determineAlertStatus("n1", entityType, int(in.InfraContext.Infra.OrgTypeID), in.InfraContext.Infra.Enabled)

	alarmMetadata, _ := gojson.Marshal(map[string]any{"description": getString(in.Payload, "description")})

	row := AlertN1Row{
		OrgID:            shared.OrgID(orgID),
		VenueID:          shared.VenueID(getInt64(in.Payload, "venue_id")),
		AlertID:          alertID,
		AlertType:        catalog.AlertTypeName("n1"),
		Description:      getString(in.Payload, "description"),
		CreatedAt:        in.PayloadTimestamp,
		UpdatedAt:        in.PayloadTimestamp,
		AlertImpact:      impact,
		AlertCode:        "alr_11",
		AffectedEntities: affectedEntities,
		AffectedVenues:   affectedVenues,
		AffectedInfras:   affectedInfras,
		InfraID:          infraIDToStore,
		DisplayName:      getString(in.Payload, "display_name"),
		MetadataPayload:  alarmMetadata,
		AlertStatus:      status,
	}
	return s.store.InsertAlertN1(ctx, row)
}

// ----------------------------------------------------------------
// N2 — firmware notification (multi-org, with venue-level webhooks)
// ----------------------------------------------------------------

// handleN2Raise drives the firmware-notification raise path. The
// shape is verbose because the firmware notification semantics are:
// each `orgs[i]` becomes a row in the alerts table; each
// `orgs[i].venues[*]` becomes a webhook; any deleted venues are
// removed from the cumulative affected_{venues,infras} arrays.
//
// Per-org bulk INSERT and the "ack-others" cascade are each
// delegated to the store.
func (s *NotificationService) handleN2Raise(ctx context.Context, in Inputs) error {
	update, _ := in.Payload["update"].(bool)
	webhookOpt, hasWebhookOpt := in.Payload["webhook"].(bool)
	alertID := getInt64(in.Payload, "alert_id")

	orgsArray := getList(in.Payload, "orgs")
	if len(orgsArray) == 0 {
		return errors.New("alerts: n2 empty orgs list")
	}

	var processedOrgs []shared.OrgID
	var newRows []AlertN2Row

	for _, orgEntry := range orgsArray {
		orgMap, ok := orgEntry.(map[string]any)
		if !ok {
			continue
		}
		orgID := shared.OrgID(getInt64(orgMap, "org_id"))
		if orgID == 0 {
			continue
		}

		var existingAffectedVenues, existingAffectedInfras []int64
		var existingAffectedEntities []byte
		var existingFound bool
		var existingID int64
		if update {
			existing, ok, err := s.store.LookupAlertByOrg(ctx, alertID, orgID)
			if err != nil {
				return fmt.Errorf("alerts: n2 lookup: %w", err)
			}
			if ok {
				existingAffectedVenues = existing.AffectedVenues
				existingAffectedInfras = existing.AffectedInfras
				existingAffectedEntities = existing.AffectedEntities
				existingFound = true
				existingID = existing.ID
			}
		}

		venues := getList(orgMap, "venues")
		if len(venues) == 0 {
			continue
		}

		venuesList := make([]map[string]any, 0, len(venues))

		for _, v := range venues {
			venueMap, ok := v.(map[string]any)
			if !ok {
				continue
			}

			// Per-venue webhook fan-out (gated by `webhook` field).
			if !hasWebhookOpt || webhookOpt {
				_ = s.fireFirmwareVenueWebhook(ctx, orgMap, venueMap, in.Payload, in.PayloadTimestamp)
			}

			venueID := getInt64(venueMap, "venueId")
			if isDeleted, _ := venueMap["deleted"].(bool); isDeleted {
				existingAffectedVenues = removeInt64(existingAffectedVenues, venueID)
				for _, inf := range getList(venueMap, "infras") {
					infMap, _ := inf.(map[string]any)
					existingAffectedInfras = removeInt64(existingAffectedInfras, getInt64(infMap, "infraId"))
				}
				continue
			}

			// Skip duplicate venue if already in existing affected_entities.
			shouldAdd := true
			if update && len(existingAffectedEntities) > 0 {
				var entities []map[string]any
				if err := gojson.Unmarshal(existingAffectedEntities, &entities); err == nil {
					for _, ent := range entities {
						existingVenues := getList(ent, "venues")
						for _, ev := range existingVenues {
							evMap, _ := ev.(map[string]any)
							if getInt64(evMap, "venue_id") == venueID {
								shouldAdd = false
								break
							}
						}
						if !shouldAdd {
							break
						}
					}
				}
			}
			if shouldAdd {
				existingAffectedVenues = append(existingAffectedVenues, venueID)
			}

			venueObj := map[string]any{
				"venue_id":       venueID,
				"venue_name":     getString(venueMap, "venueName"),
				"scheduled_date": venueMap["scheduleDate"],
			}

			infras := getList(venueMap, "infras")
			if len(infras) > 0 {
				infrasList := make([]map[string]any, 0, len(infras))
				for _, inf := range infras {
					infMap, _ := inf.(map[string]any)
					infraID := getInt64(infMap, "infraId")
					if shouldAdd {
						existingAffectedInfras = append(existingAffectedInfras, infraID)
					}
					cat := "ap"
					if int(getInt64(infMap, "infraCategory")) == 2 {
						cat = "switch"
					}
					infrasList = append(infrasList, map[string]any{
						"infra_id":       infraID,
						"infra_name":     getString(infMap, "infraName"),
						"infra_category": cat,
					})
				}
				venueObj["infrastructure"] = infrasList
			}
			venuesList = append(venuesList, venueObj)
		}

		if len(venuesList) == 0 {
			continue
		}

		processedOrgs = append(processedOrgs, orgID)
		orgObj := map[string]any{
			"org_id":   orgID.Int64(),
			"org_name": getString(orgMap, "org_name"),
			"venues":   venuesList,
		}
		entitiesJSON, _ := gojson.Marshal([]map[string]any{orgObj})
		metadataPayload, _ := gojson.Marshal(getMap(in.Payload, "payload"))
		impact := impactLevel(getString(in.Payload, "impact"))

		row := AlertN2Row{
			OrgID:            orgID,
			VenueID:          shared.VenueID(getInt64(in.Payload, "venue_id")),
			AlertID:          alertID,
			AlertType:        catalog.AlertTypeName("n2"),
			CreatedAt:        in.PayloadTimestamp,
			UpdatedAt:        in.PayloadTimestamp,
			AlertImpact:      impact,
			AlertCode:        "alr_10",
			AffectedEntities: entitiesJSON,
			AffectedVenues:   existingAffectedVenues,
			AffectedInfras:   existingAffectedInfras,
			DisplayName:      getString(in.Payload, "display_name"),
			MetadataPayload:  metadataPayload,
			AlertStatus:      "open",
		}

		if update {
			// Reuse the lookup from earlier in the loop.
			if !existingFound || existingID == 0 {
				if err := s.store.InsertAlertN2(ctx, row); err != nil {
					return fmt.Errorf("alerts: n2 insert (update path): %w", err)
				}
			} else {
				if err := s.store.UpdateAlertN2(ctx, AlertN2UpdateParams{
					UpdatedAt:        in.PayloadTimestamp,
					AffectedEntities: entitiesJSON,
					AffectedVenues:   existingAffectedVenues,
					AffectedInfras:   existingAffectedInfras,
					MetadataPayload:  metadataPayload,
					AlertType:        row.AlertType,
					AlertID:          alertID,
					OrgID:            orgID,
				}); err != nil {
					return fmt.Errorf("alerts: n2 update: %w", err)
				}
			}
		} else {
			newRows = append(newRows, row)
		}
	}

	// Bulk INSERT for non-update path.
	if !update && len(newRows) > 0 {
		for _, row := range newRows {
			if err := s.store.InsertAlertN2(ctx, row); err != nil {
				return fmt.Errorf("alerts: n2 bulk insert: %w", err)
			}
		}
	}

	// Acknowledge alerts for orgs not in processedOrgs.
	if len(processedOrgs) > 0 {
		acked, err := s.store.AckAlertsExceptOrgs(ctx, alertID, processedOrgs, in.PayloadTimestamp)
		if err != nil {
			return fmt.Errorf("alerts: n2 ack-others: %w", err)
		}
		if err := s.store.MoveAcksToClosed(ctx, acked); err != nil {
			return fmt.Errorf("alerts: n2 move-acks: %w", err)
		}
	} else {
		acked, err := s.store.AckAlertsAllOrgs(ctx, alertID, in.PayloadTimestamp)
		if err != nil {
			return fmt.Errorf("alerts: n2 ack-all: %w", err)
		}
		if err := s.store.MoveAcksToClosed(ctx, acked); err != nil {
			return fmt.Errorf("alerts: n2 move-acks-all: %w", err)
		}
	}
	return nil
}

// ----------------------------------------------------------------
// N0 / N1 ack — standard ack handler
// ----------------------------------------------------------------

func (s *NotificationService) handleStandardAck(ctx context.Context, in Inputs) error {
	alertType := strings.ToLower(in.AlertType)
	mapping := catalog.AlertTypeName(alertType)
	alertID := getInt64(in.Payload, "alert_id")

	var p AckStandardParams
	p.UpdatedAt = in.PayloadTimestamp
	p.AlertType = mapping
	p.AlertCode = in.AlertCode

	if alertType == "n1" {
		p.IsN1 = true
		p.AlertID = alertID
		entityType := int(getInt64(in.Payload, "entity_type"))
		if entityType == 2 && (!in.InfraContext.Infra.Enabled || int(in.InfraContext.Infra.OrgTypeID) == 4) {
			prev, _, _ := s.store.PrevAlertStatus(ctx, alertID, "alr_11", true)
			if prev == "silent" {
				p.AlertStatus = "silent_acknowledge"
			} else {
				p.AlertStatus = "acknowledge"
			}
		} else {
			p.AlertStatus = "acknowledge"
		}
	} else {
		// N0
		infraID := shared.InfraID(getInt64(in.Payload, "infra_id"))
		p.InfraID = infraID
		if !in.InfraContext.Infra.Enabled || int(in.InfraContext.Infra.OrgTypeID) == 4 {
			prev, _, _ := s.store.PrevAlertStatus(ctx, infraID.Int64(), in.AlertCode, false)
			if prev == "silent" {
				p.AlertStatus = "silent_acknowledge"
			} else {
				p.AlertStatus = "acknowledge"
			}
		} else {
			p.AlertStatus = "acknowledge"
		}
	}

	acked, err := s.store.AckAlertStandard(ctx, p)
	if err != nil {
		return fmt.Errorf("alerts: standard ack: %w", err)
	}
	if err := s.store.MoveAcksToClosed(ctx, acked); err != nil {
		return fmt.Errorf("alerts: standard move-acks: %w", err)
	}

	if alertType == "n0" && len(acked) > 0 {
		s.fireN0AckWebhooks(ctx, in, acked)
	}
	return nil
}

// ----------------------------------------------------------------
// N2 ack handler
// ----------------------------------------------------------------

func (s *NotificationService) handleN2Ack(ctx context.Context, in Inputs) error {
	alertID := getInt64(in.Payload, "alert_id")
	orgID := shared.OrgID(getInt64(in.Payload, "org_id"))
	venueID := shared.VenueID(getInt64(in.Payload, "venue_id"))
	infraID := shared.InfraID(getInt64(in.Payload, "infra_id"))
	isDeleted, _ := in.Payload["deleted"].(bool)
	webhookOpt, hasWebhookOpt := in.Payload["webhook"].(bool)

	moveRequired := orgID == 0 || (venueID == 0 && infraID == 0)

	acked, err := s.store.AckAlertN2(ctx, AckN2Params{
		AlertID:    alertID,
		AlertType:  catalog.AlertTypeName("n2"),
		OrgID:      orgID,
		VenueID:    venueID,
		InfraID:    infraID,
		UpdatedAt:  in.PayloadTimestamp,
		MoveToClosed: moveRequired,
	})
	if err != nil {
		return fmt.Errorf("alerts: n2 ack: %w", err)
	}

	if moveRequired {
		if err := s.store.MoveAcksToClosed(ctx, acked); err != nil {
			return fmt.Errorf("alerts: n2 ack move: %w", err)
		}
	}

	if isDeleted && (!hasWebhookOpt || webhookOpt) && len(acked) > 0 {
		s.fireFirmwareCancellationWebhooks(ctx, acked)
	}
	return nil
}

// ----------------------------------------------------------------
// N3 — webhook only (no DB write, just template + publish)
// ----------------------------------------------------------------

func (s *NotificationService) handleN3Webhook(ctx context.Context, in Inputs) error {
	if s.webhook == nil {
		return nil
	}
	metadata := getMap(getMap(in.Payload, "payload"), "metadata")
	desc := s.renderAlertDescription(ctx, in.AlertCode, metadata)
	wh := s.buildWebhookPayloadStructure("alarm", formatPyTimestamp(in.PayloadTimestamp), in)
	if payload, ok := wh["payload"].(map[string]any); ok {
		payload["description"] = desc
	}
	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.webhook.Send(ctx, getInt64(in.Payload, "org_id"), body, in.AlertCode)
}

// ----------------------------------------------------------------
// Helpers — webhook builders, description renderer, alert status,
// permissive type coercion for inbound payload maps.
// ----------------------------------------------------------------

func (s *NotificationService) fireN0Webhook(ctx context.Context, in Inputs, row ExistingAlert) {
	if s.webhook == nil {
		return
	}
	wh := s.buildWebhookPayloadStructure("alarm", row.CreatedAt.UTC().Format("2006-01-02 15:04:05"), in)
	if payload, ok := wh["payload"].(map[string]any); ok {
		payload["alarm_id"] = row.AlertID
		payload["display_name"] = row.DisplayName
		payload["description"] = s.renderAlertDescription(ctx, row.AlertCode, decodeMetadata(row.MetadataPayload))
		payload["severity"] = severityString(row.AlertImpact)
		payload["status"] = "active"
	}
	body, _ := gojson.Marshal(wh)
	_ = s.webhook.Send(ctx, row.OrgID.Int64(), body, row.AlertCode)
}

func (s *NotificationService) fireN0AckWebhooks(ctx context.Context, in Inputs, acks []ExistingAlert) {
	if s.webhook == nil {
		return
	}
	for _, ack := range acks {
		shouldSend := (int(in.InfraContext.Infra.OrgTypeID) == 4 || !in.InfraContext.Infra.Enabled) && ack.AlertCode == "alr_1"
		if !shouldSend && int(in.InfraContext.Infra.OrgTypeID) != 4 && in.InfraContext.Infra.Enabled {
			shouldSend = true
		}
		if !shouldSend {
			continue
		}
		wh := s.buildWebhookPayloadStructure("alarm", ack.UpdatedAt.UTC().Format("2006-01-02 15:04:05"), in)
		payload := wh["payload"].(map[string]any)
		payload["alarm_id"] = ack.AlertID
		payload["display_name"] = getString(in.Payload, "display_name")
		payload["description"] = s.renderAlertDescription(ctx, ack.AlertCode, decodeMetadata(ack.MetadataPayload))
		payload["severity"] = severityString(ack.AlertImpact)
		payload["status"] = "inactive"

		// pipeline.{ap,switch}.up: append dhcp-vsi.
		eventType := getString(in.Payload, "type")
		if (eventType == "pipeline.ap.up" || eventType == "pipeline.switch.up") && in.InfraContext.Stats.DhcpVSI != "" {
			if infra, ok := payload["infra"].(map[string]any); ok {
				var dhcp map[string]any
				if err := gojson.Unmarshal([]byte(in.InfraContext.Stats.DhcpVSI), &dhcp); err == nil {
					infra["dhcp-vsi"] = dhcp
				}
			}
		}
		body, _ := gojson.Marshal(wh)
		_ = s.webhook.Send(ctx, ack.OrgID.Int64(), body, ack.AlertCode)
	}
}

func (s *NotificationService) fireFirmwareVenueWebhook(ctx context.Context, org map[string]any, venue map[string]any, payload map[string]any, ts time.Time) error {
	if s.webhook == nil {
		return nil
	}
	displayName := getString(payload, "display_name")
	description := getString(payload, "description")
	if isDeleted, _ := venue["deleted"].(bool); isDeleted {
		displayName = "Firmware Update Cancelled"
		description = strings.ReplaceAll(description, "scheduled", "cancelled")
	} else if isResched, _ := venue["rescheduled"].(bool); isResched {
		displayName = "Firmware Update Rescheduled"
		description = strings.ReplaceAll(description, "scheduled", "rescheduled")
	}

	wh := map[string]any{
		"type":      "event",
		"timestamp": formatPyTimestamp(ts),
		"payload": map[string]any{
			"org": map[string]any{
				"id":   getInt64(org, "org_id"),
				"name": getString(org, "org_name"),
			},
			"venue": map[string]any{
				"id":   getInt64(venue, "venueId"),
				"name": getString(venue, "venueName"),
			},
			"severity":         "minor",
			"firmware_version": getString(getMap(payload, "payload"), "scheduled_version"),
			"scheduled_date":   venue["scheduleDate"],
			"schedule_id":      getInt64(payload, "alert_id"),
			"display_name":     displayName,
			"description":      description,
		},
	}
	body, _ := gojson.Marshal(wh)
	return s.webhook.Send(ctx, getInt64(org, "org_id"), body, "")
}

func (s *NotificationService) fireFirmwareCancellationWebhooks(ctx context.Context, acks []ExistingAlert) {
	if s.webhook == nil {
		return
	}
	for _, ack := range acks {
		var entities []map[string]any
		if err := gojson.Unmarshal(ack.AffectedEntities, &entities); err != nil {
			continue
		}
		for _, ent := range entities {
			orgID := getInt64(ent, "org_id")
			orgName := getString(ent, "org_name")
			meta := decodeMetadata(ack.MetadataPayload)
			scheduledVersion := getString(meta, "scheduled_version")

			venues := getList(ent, "venues")
			for _, v := range venues {
				vMap, _ := v.(map[string]any)
				wh := map[string]any{
					"type":      "event",
					"timestamp": formatPyTimestamp(ack.UpdatedAt),
					"payload": map[string]any{
						"org": map[string]any{
							"id":   orgID,
							"name": orgName,
						},
						"venue": map[string]any{
							"id":   getInt64(vMap, "venue_id"),
							"name": getString(vMap, "venue_name"),
						},
						"severity":         "minor",
						"firmware_version": scheduledVersion,
						"scheduled_date":   vMap["scheduled_date"],
						"schedule_id":      ack.AlertID,
						"display_name":     "Firmware Update Cancelled",
						"description":      fmt.Sprintf("A firmware update to %s is cancelled", scheduledVersion),
					},
				}
				body, _ := gojson.Marshal(wh)
				_ = s.webhook.Send(ctx, orgID, body, "")
			}
		}
	}
}

func (s *NotificationService) fireAlertPushNotification(ctx context.Context, in Inputs, impact int) {
	if s.pushSink == nil {
		return
	}
	innerPayload := getMap(in.Payload, "payload")
	_ = s.pushSink.SendForAlert(ctx, PushAlertPayload{
		DeviceSerial: in.InfraContext.Infra.DeviceSerial.String(),
		OrgID:        in.InfraContext.Infra.OrgID.Int64(),
		OrgName:      in.InfraContext.Infra.OrgName,
		VenueID:      in.InfraContext.Infra.VenueID.Int64(),
		VenueName:    in.InfraContext.Infra.VenueName,
		InfraID:      in.InfraContext.Infra.InfraID.Int64(),
		InfraName:    in.InfraContext.Infra.InfraName,
		Code:         in.AlertCode,
		Impact:       impact,
		Timestamp:    in.PayloadTimestamp,
		IPAddress:    getString(innerPayload, "ip_address"),
		AAAServer:    getString(innerPayload, "aaa_server"),
	})
}

// buildWebhookPayloadStructure returns a webhook map ready for gojson
// encoding.
func (s *NotificationService) buildWebhookPayloadStructure(webhookType string, ts string, in Inputs) map[string]any {
	infra := in.InfraContext.Infra
	wh := map[string]any{
		"type":      webhookType,
		"timestamp": ts,
		"payload": map[string]any{
			"org": map[string]any{
				"id":   infra.OrgID.Int64(),
				"name": infra.OrgName,
			},
			"venue": map[string]any{
				"id":   infra.VenueID.Int64(),
				"name": infra.VenueName,
			},
			"infra": map[string]any{
				"id":    infra.InfraID.Int64(),
				"name":  infra.InfraName,
				"type":  lower(infraTypeName(infra.InfraCategory)),
				"mac":   infra.DeviceSerial.String(),
				"model": infra.InfraSerial,
			},
		},
	}
	return wh
}

// renderAlertDescription substitutes catalog placeholders against the
// supplied metadata. The venue_alr_9 branch is handled here as well;
// for the rare case the caller's metadata didn't include a resolved
// infra_name we fall through to the store lookup.
func (s *NotificationService) renderAlertDescription(ctx context.Context, alertCode string, metadata map[string]any) string {
	meta, _ := catalog.LookupAlertCode(alertCode)

	if alertCode == "venue_alr_9" {
		// Two-template branch: category 2 uses a different template
		// than the default.
		category := int(getInt64(metadata, "category"))
		bssid := getString(metadata, "bssid")
		var ssid, offlineAPName string
		descTmpl := meta.Description
		var byDescriptions []string

		for _, report := range getList(metadata, "reported_by") {
			reportMap, _ := report.(map[string]any)
			localTmpl := descTmpl
			for k, v := range reportMap {
				switch {
				case k == "infra_id" || (category == 2 && k == "offline_infra_id"):
					name, _, _ := s.store.LookupInfraDisplayName(ctx, getInt64Direct(v))
					if k == "infra_id" {
						k = "infra_name"
					} else {
						// offline_infra_id branch: also captures offlineAPName.
						k = "offline_infra_name"
						offlineAPName = name
					}
					v = name
				case k == "ssid":
					ssid = fmt.Sprintf("%v", v)
				case k == "rssi_avg":
					v = getInt64Direct(v)
				}
				localTmpl = strings.ReplaceAll(localTmpl, "<"+k+">", fmt.Sprintf("%v", v))
			}
			byDescriptions = append(byDescriptions, localTmpl)
		}

		if category == 2 {
			return fmt.Sprintf("AP %s is disconnected from Cloud, still broadcasting SSID %s. Detected by %s",
				offlineAPName, ssid, strings.Join(byDescriptions, "; "))
		}
		return fmt.Sprintf("Unknown AP broadcasting SSID %s with BSSID %s detected by %s",
			ssid, bssid, strings.Join(byDescriptions, "; "))
	}

	// Per-code description resolution:
	//   - alr_13: rendered description from metadata (set at raise time
	//     by evaluateTemperature; varies high vs low temp).
	//   - alr_17: Description1 when suggested_infra_type_id is null
	//     (unsupported device — model change not available); otherwise
	//     the standard Description.
	//   - default: catalog Description.
	var tmpl string
	switch alertCode {
	case "alr_13":
		tmpl = getString(metadata, "description")
	case "alr_17":
		tmpl = meta.Description
		if suggestedID, exists := metadata["suggested_infra_type_id"]; !exists || suggestedID == nil {
			if meta.Description1 != "" {
				tmpl = meta.Description1
			}
		}
	default:
		tmpl = meta.Description
	}

	if names, ok := metadata["network_names"].([]any); ok {
		strs := make([]string, 0, len(names))
		for _, n := range names {
			strs = append(strs, fmt.Sprintf("%v", n))
		}
		metadata["networks"] = strings.Join(strs, ", ")
	}
	for k, v := range metadata {
		tmpl = strings.ReplaceAll(tmpl, "<"+k+">", fmt.Sprintf("%v", v))
	}
	return tmpl
}

// determineAlertStatus maps the alert/infra combination to "open"
// or "silent".
func determineAlertStatus(alertType string, entityType int, infraOrgTypeID int, infraEnabled bool) string {
	isVirtualWarehouse := infraOrgTypeID == 4
	isInfraLevel := alertType == "n0" || (alertType == "n1" && entityType == 2)

	if isInfraLevel && isVirtualWarehouse {
		return "silent"
	}
	if isInfraLevel && !isVirtualWarehouse {
		if infraEnabled {
			return "open"
		}
		return "silent"
	}
	return "open"
}

// impactLevel maps an impact string to its numeric level.
func impactLevel(s string) int {
	switch strings.ToLower(s) {
	case "low":
		return 0
	case "medium":
		return 1
	case "high":
		return 2
	}
	return -1
}

// severityString maps the impact integer to a severity label.
func severityString(impact int) string {
	switch impact {
	case 0:
		return "minor"
	case 1:
		return "major"
	case 2:
		return "critical"
	}
	return "unknown"
}

func lower(s string) string { return strings.ToLower(s) }

// formatPyTimestamp renders a tz-aware datetime in the
// "YYYY-MM-DD HH:MM:SS.ffffff+00:00" form expected by downstream
// consumers of alert webhook payloads. Zero time renders as "".
func formatPyTimestamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format("2006-01-02 15:04:05.000000-07:00")
}

func decodeMetadata(b []byte) map[string]any {
	if len(b) == 0 {
		return nil
	}
	var m map[string]any
	_ = gojson.Unmarshal(b, &m)
	return m
}

func removeInt64(arr []int64, v int64) []int64 {
	out := arr[:0]
	for _, x := range arr {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

// getInt64 / getString / getList / getMap — permissive coercion for
// inbound payload maps with mixed types.
func getInt64(m map[string]any, key string) int64 {
	if m == nil {
		return 0
	}
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	return getInt64Direct(v)
}

func getInt64Direct(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		var n int64
		_, _ = fmt.Sscanf(x, "%d", &n)
		return n
	}
	return 0
}

func getString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

func getList(m map[string]any, key string) []any {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	if list, ok := v.([]any); ok {
		return list
	}
	return nil
}

func getMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	if mm, ok := v.(map[string]any); ok {
		return mm
	}
	return nil
}

package app

import (
	"context"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/config"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/events"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/notification"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shard_startup"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/tickets"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topology"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topomap"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/vendor"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/webhook"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/db"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/db/store"
	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
	rediscache "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis/cache"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline/flows"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/delivery"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// builtServices is the bundle returned by buildProcessors: the
// processors map (topic → Processor) plus the long-lived background
// services that the App layer needs to manage (graceful shutdown,
// readiness probes).
//
// Right now only the shard-startup dispatcher needs lifecycle
// management — every other domain service is request-scoped.
type builtServices struct {
	processors map[string]pipeline.Processor
	shardSvc   *shard_startup.Service
}

// buildProcessors wires every flow that has shipped. The
// infrastructure service is shared across flows so the cache lookup
// is a single source of truth.
//
// Returns the processor map keyed by topic name, plus the
// shard-startup service whose background dispatcher must be Stop()'d
// on shutdown.
func buildProcessors(cfg *config.Config, pool *db.Pool, redis *infraredis.Client, producer *kafka.Producer) (builtServices, error) {
	out := builtServices{
		processors: map[string]pipeline.Processor{},
	}
	infraCache := rediscache.NewInfrastructureCache(redis)
	infraStore := store.NewInfrastructureStore(pool.Pool)
	infraSvc := infrastructure.NewService(infraCache, infraStore)

	// State cache shared across connection and state processors for
	// firmware upgrade reboot correlation
	stateCache := rediscache.NewStateCache(redis)

	// --- connection ---
	connProc, err := buildConnectionProcessor(cfg, pool, producer, infraSvc, stateCache)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: connection processor: %w", err)
	}
	out.processors[cfg.Kafka.ConnectionTopic] = connProc

	// --- state ---
	stateProc, err := buildStateProcessor(cfg, pool, redis, producer, infraSvc, stateCache)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: state processor: %w", err)
	}
	out.processors[cfg.Kafka.StateTopic] = stateProc

	// --- shared services for notification + topology ---
	// Webhook delivery is shared between the alerts notification
	// path, the events flow's webhook fan-out, and the tickets flow.
	webhookSvc, err := buildWebhookService(cfg, pool, redis, producer)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: webhook service: %w", err)
	}

	// Websocket + push delivery wrap the same producer. Both topics
	// are hard-coded inside the delivery package.
	wsDelivery, err := delivery.NewWebsocketDelivery(producer)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: websocket delivery: %w", err)
	}
	pushDelivery, err := delivery.NewPushDelivery(producer)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: push delivery: %w", err)
	}

	// Client domain — used by both the events service and (via
	// validate_userdevice_event) the topology UE path.
	vendorAdapter := &vendorLookupAdapter{lookup: vendor.Default()}
	clientStore := store.NewClientStore(pool.Pool)
	clientSvc, err := client.NewService(clientStore, vendorAdapter)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: client service: %w", err)
	}

	// Events domain — owns the timeline + UE event + GW logs flow.
	eventsStore := store.NewEventsStore(pool.Pool)
	eventsSvc, err := events.NewService(events.Config{
		Pool:          pool.Pool,
		Store:         eventsStore,
		Client:        clientSvc,
		ClientStore:   clientStore,
		Webhook:       webhookSvc,
		Websocket:     wsDelivery,
		Push:          pushDelivery,
		InfraCache:    infraCache,
		FirmwareCache: stateCache, // Firmware upgrade reboot tracking
		CGWMode:       true,       // CGW pipeline; topology owns UE events
	})
	if err != nil {
		return builtServices{}, fmt.Errorf("app: events service: %w", err)
	}

	// Tickets domain — webhook-only.
	ticketsStore := store.NewTicketsStore(pool.Pool)
	ticketsSvc, err := tickets.NewService(ticketsStore, webhookSvc)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: tickets service: %w", err)
	}

	// Alerts notification path (separate from the state-flow alerts).
	alertsNotifStore := store.NewAlertsNotificationStore(pool.Pool)
	alertsNotifSvc, err := alerts.NewNotificationService(alertsNotifStore, webhookSvc, &alertsPushAdapter{push: pushDelivery})
	if err != nil {
		return builtServices{}, fmt.Errorf("app: alerts notification service: %w", err)
	}

	// Identity hydration cache.
	identityCache := rediscache.NewIdentityCache(redis)

	// --- notification flow ---
	notificationSvc, err := notification.NewService(notification.Config{
		Infra:    infraSvc,
		Alerts:   alertsNotifSvc,
		Tickets:  ticketsSvc,
		Events:   eventsSvc,
		Identity: &identityAdapter{cache: identityCache},
		CGWMode:  true,
	})
	if err != nil {
		return builtServices{}, fmt.Errorf("app: notification service: %w", err)
	}

	// One processor per notification topic. The same service handles
	// all three; each processor stamps its topic name on the inbound
	// event so the service picks the right normalizer.
	for _, t := range []string{cfg.Kafka.APEventsTopic, cfg.Kafka.CloudEventsTopic} {
		if t == "" {
			continue
		}
		p, err := flows.NewNotificationProcessor(t, notificationSvc)
		if err != nil {
			return builtServices{}, fmt.Errorf("app: notification processor for %q: %w", t, err)
		}
		out.processors[t] = p
	}

	// --- shard startup (background daemon) ---
	shardStartupStore := store.NewShardStartupStore(pool.Pool)
	shardStartupDelivery, err := delivery.NewShardStartupDelivery(
		producer,
		cfg.Kafka.CGWConnectionTopic,
		cfg.Kafka.CGWTopologyTopic,
		cfg.Kafka.CGWCNCTopic,
	)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: shard startup delivery: %w", err)
	}
	shardSvc, err := shard_startup.NewService(shard_startup.Config{
		Store:     shardStartupStore,
		Publisher: shardStartupDelivery,
	})
	if err != nil {
		return builtServices{}, fmt.Errorf("app: shard startup service: %w", err)
	}
	out.shardSvc = shardSvc

	// --- topology flow ---
	topologyCNCDelivery, err := delivery.NewTopologyCNCDelivery(producer, cfg.Kafka.CGWCNCTopic)
	if err != nil {
		return builtServices{}, fmt.Errorf("app: topology CNC delivery: %w", err)
	}
	topologySvc, err := topology.NewService(topology.Config{
		Infra:        infraSvc,
		Events:       eventsSvc,
		CNCPublisher: &topologyCNCAdapter{delivery: topologyCNCDelivery},
		ShardStartup: shardSvc,
		CGWMode:      true,
	})
	if err != nil {
		return builtServices{}, fmt.Errorf("app: topology service: %w", err)
	}
	if cfg.Kafka.ClientEventsTopic != "" {
		topoProc, err := flows.NewTopologyProcessor(cfg.Kafka.ClientEventsTopic, topologySvc)
		if err != nil {
			return builtServices{}, fmt.Errorf("app: topology processor: %w", err)
		}
		out.processors[cfg.Kafka.ClientEventsTopic] = topoProc
	}

	// --- topomap (cnc_res) flow ---
	// In-process reconciler triggered by the topology flow's gap
	// detector; consumes CGW's full-graph snapshot on cnc_res.
	if cfg.Kafka.CNCResTopic != "" {
		topomapStore := store.NewTopomapStore(pool.Pool)
		topomapDelivery, err := delivery.NewTopomapDelivery(producer, cfg.Kafka.CloudEventsTopic)
		if err != nil {
			return builtServices{}, fmt.Errorf("app: topomap delivery: %w", err)
		}
		topomapSvc, err := topomap.NewService(topomap.Config{
			Store:     topomapStore,
			Publisher: topomapDelivery,
			Vendor:    topomap.DefaultVendorLookup(),
			AAA:       clientSvc,
		})
		if err != nil {
			return builtServices{}, fmt.Errorf("app: topomap service: %w", err)
		}
		topomapProc, err := flows.NewTopomapProcessor(cfg.Kafka.CNCResTopic, topomapSvc)
		if err != nil {
			return builtServices{}, fmt.Errorf("app: topomap processor: %w", err)
		}
		out.processors[cfg.Kafka.CNCResTopic] = topomapProc
	}

	return out, nil
}

// buildWebhookService wires the webhook domain (store + queue +
// publisher) into a *webhook.Service. Shared by alerts/notification,
// events, and tickets.
func buildWebhookService(cfg *config.Config, pool *db.Pool, redis *infraredis.Client, producer *kafka.Producer) (*webhook.Service, error) {
	whStore := store.NewWebhookStore(pool.Pool)
	whQueue := rediscache.NewWebhookQueueCounter(redis)
	whPub, err := delivery.NewWebhookPublisher(producer, cfg.Kafka.WebhookTopic)
	if err != nil {
		return nil, err
	}
	return webhook.NewService(whStore, whQueue, whPub)
}

// vendorLookupAdapter adapts vendor.Lookup (which exposes
// LookupByMAC) to the client.VendorLookup interface (which expects
// Lookup). Keeps the client domain unaware of the vendor impl.
type vendorLookupAdapter struct {
	lookup *vendor.Lookup
}

func (a *vendorLookupAdapter) Lookup(m shared.MAC) string {
	return a.lookup.LookupByMAC(m)
}

// alertsPushAdapter bridges *delivery.PushDelivery to alerts.PushSink.
type alertsPushAdapter struct {
	push *delivery.PushDelivery
}

func (a *alertsPushAdapter) SendForAlert(ctx context.Context, p alerts.PushAlertPayload) error {
	if a == nil || a.push == nil {
		return nil
	}
	return a.push.Send(ctx, delivery.PushPayload{
		DeviceSerial: p.DeviceSerial,
		OrgID:        p.OrgID,
		OrgName:      p.OrgName,
		VenueID:      p.VenueID,
		VenueName:    p.VenueName,
		InfraID:      p.InfraID,
		InfraName:    p.InfraName,
		Title:        p.Code, // catalog substitution lives in the alerts service; pass-through
		Description:  "",     // alerts package doesn't pre-render — push delivery does the templating
		Impact:       p.Impact,
		Timestamp:    p.Timestamp,
	})
}

// identityAdapter bridges *rediscache.IdentityCache to
// notification.IdentityCache (different package-local Identity types).
type identityAdapter struct {
	cache *rediscache.IdentityCache
}

func (a *identityAdapter) Lookup(ctx context.Context, identityID string) (notification.Identity, error) {
	if a == nil || a.cache == nil {
		return notification.Identity{}, nil
	}
	v, err := a.cache.Lookup(ctx, identityID)
	if err != nil {
		return notification.Identity{}, err
	}
	return notification.Identity{Email: v.Email, UserName: v.UserName}, nil
}

// topologyCNCAdapter bridges the topology domain's CNCPublisher
// contract to the delivery package's TopologyCNCDelivery — the two
// were split to break an import cycle (see delivery/topology.go).
type topologyCNCAdapter struct {
	delivery *delivery.TopologyCNCDelivery
}

func (a *topologyCNCAdapter) PublishTopomapGenerate(ctx context.Context, p topology.TopomapGenerateRequest) error {
	if a == nil || a.delivery == nil {
		return nil
	}
	return a.delivery.PublishTopomapGenerate(ctx, delivery.TopomapGenerateRequest{
		InfraGroupID:        p.InfraGroupID,
		UUID:                p.UUID,
		HasConsumerMetadata: p.HasConsumerMetadata,
		SenderPartition:     p.SenderPartition,
		SenderID:            p.SenderID,
	})
}

func buildConnectionProcessor(cfg *config.Config, pool *db.Pool, producer *kafka.Producer, infraSvc *infrastructure.Service, stateCache *rediscache.StateCache) (pipeline.Processor, error) {
	connStore := store.NewConnectionStore(pool.Pool)
	connDelivery, err := delivery.NewConnectionDelivery(delivery.ConnectionDeliveryConfig{
		Producer:         producer,
		InfraTopic:       cfg.Kafka.InfraPayloadTopic,
		CloudEventsTopic: cfg.Kafka.CloudEventsTopic,
		InfraCategory:    cfg.Kafka.InfraPayloadCategory,
	})
	if err != nil {
		return nil, err
	}
	connSvc, err := connection.NewService(connection.Config{
		Pool:          pool.Pool,
		Store:         connStore,
		InfraSvc:      infraSvc,
		Delivery:      connDelivery,
		FirmwareCache: stateCache, // Firmware upgrade reboot protection
	})
	if err != nil {
		return nil, err
	}
	return flows.NewConnectionProcessor(cfg.Kafka.ConnectionTopic, connSvc)
}

func buildStateProcessor(cfg *config.Config, pool *db.Pool, redis *infraredis.Client, producer *kafka.Producer, infraSvc *infrastructure.Service, stateCache *rediscache.StateCache) (pipeline.Processor, error) {
	stateStore := store.NewStateStore(pool.Pool)

	alertsStore := store.NewAlertsStore(pool.Pool)
	alarmHistory := rediscache.NewAlarmHistoryCache(redis)

	notifier, err := delivery.NewAlertsNotifier(producer, cfg.Kafka.WebhookTopic)
	if err != nil {
		return nil, err
	}

	// Venue lookup with cache → DB fallback. The infra cache has no
	// TTL in this codebase, so trusting infraCtx.Infra.VenueState
	// would let a stale state-3 (commissioning) hash key suppress
	// alert evaluation indefinitely after a venue goes live.
	venueCache := rediscache.NewVenueCache(redis)
	venueStore := store.NewVenueStore(pool.Pool)
	venueLookup := rediscache.NewVenueLookup(venueCache, venueStoreShim{venueStore})

	alertsSvc, err := alerts.NewService(alerts.Config{
		Store:    alertsStore,
		History:  alarmHistory,
		Notifier: notifier,
		Venue:    venueLookup,
	})
	if err != nil {
		return nil, err
	}

	rebootSink, err := delivery.NewStateDelivery(producer, cfg.Kafka.CloudEventsTopic)
	if err != nil {
		return nil, err
	}

	stateSvc, err := state.NewService(state.Config{
		Pool:   pool.Pool,
		Store:  stateStore,
		Cache:  stateCache,
		Infra:  infraSvc,
		Alerts: alertsSvc,
		Reboot: rebootSink,
	})
	if err != nil {
		return nil, err
	}
	return flows.NewStateProcessor(cfg.Kafka.StateTopic, stateSvc)
}

// venueStoreShim adapts *store.VenueStore (which returns store.VenueRow)
// to the rediscache.VenueStoreReader contract (which returns
// rediscache.Venue). Two distinct row types — kept that way so the
// cache package doesn't import infra/db/store.
type venueStoreShim struct {
	inner *store.VenueStore
}

func (s venueStoreShim) GetVenue(ctx context.Context, venueID int64) (rediscache.Venue, bool, error) {
	row, ok, err := s.inner.GetVenue(ctx, venueID)
	if err != nil || !ok {
		return rediscache.Venue{}, ok, err
	}
	return rediscache.Venue{
		VenueID:   row.VenueID,
		VenueName: row.VenueName,
		State:     row.State,
	}, true, nil
}

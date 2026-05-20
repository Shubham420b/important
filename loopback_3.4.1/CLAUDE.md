# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Development
npm run build           # TypeScript compilation (outputs to dist/)
npm run build:watch     # Watch mode compilation
npm run rebuild         # Clean dist/ and rebuild

# Testing & Linting
npm test                # Rebuild → run mocha tests in dist/__tests__ → lint
npm run test:dev        # Run compiled tests + lint (no rebuild)
npm run lint            # ESLint + Prettier check
npm run lint:fix        # Auto-fix ESLint + Prettier violations

# Running
npm start               # Rebuild then start (node -r source-map-support/register .)
npm run migrate         # Build then run DB migrations

# Docker
npm run docker:build
npm run docker:run
```

To run a single test file: `./node_modules/.bin/lb-mocha --allow-console-logs "dist/__tests__/path/to/test.js"`

Note: There are currently no test files in `src/__tests__/`. The test runner targets `dist/__tests__`.

## Architecture

This is a **LoopBack 4 REST API** microservice (`TelemetryApp` in `src/application.ts`) that provides telemetry, metrics, reporting, and management APIs for the Shasta Cloud platform.

### Organization Hierarchy

The platform models a four-level org hierarchy:
- **Shasta** (level 1) → **MSP** (level 2) → **Business** (level 3) → **Virtual Warehouse** (level 4)

Permission scopes (defined in `src/global/constant.ts`): `MANAGE=4`, `DELETE=3`, `UPDATE=2`, `VIEW=1`, `NONE=0`.

### Key Architectural Patterns

**LoopBack Components** (`src/components/`): Each component encapsulates a bounded concern and is registered in `application.ts`. Components are: `KafkaComponent`, `RedisComponent`, `AWSComponent`, `APIClientComponent`, `MetricsComponent`, `WebhookComponent`, `TipComponent`, `CGWComponent`, `EntityComponent`, `CacheComponent`, `SessionComponent`, `UtilComponent`.

**DataGrid Services** (`src/services/datagrid/`): The primary business logic layer. Each entity type (infra, venue, org, client) has:
- A **FieldSelector** — defines which fields are returned for a query
- A **FlatGrid** / **TreeGrid** — formats rows for list/tree views
- A **GraphQueryBuilder** — builds PostgreSQL queries for graph relationships
- Specialized grids (e.g., `VenueBusinessGrid`, `OrgAlarmDashboard`) for filtered views

**Controllers** (`src/controllers/telemetry/`): Thin REST layer (~30 controllers). They inject datagrid services and repositories, then delegate all logic to services.

**Repositories** (`src/repositories/`): Standard LoopBack 4 repositories wrapping PostgreSQL via `loopback-connector-postgresql`.

**Authentication**: Dual strategy — Auth0 JWT (`JWTAuthenticationStrategy`) and a custom strategy (`CustomAuthenticationStrategy`), registered in `src/authentication/`. The JWT payload carries `orgId` and `permissions` under the `http://shasta-cloud.net/` namespace.

**Kafka** (`src/components/kafka/`): Consumes events from Kafka topics; processed by `MessageProcessorBooter`. Kafka config is sourced from environment variables and AWS MSK.

**Caching**: Two-layer — Redis (distributed) and LRU cache (in-process). `CacheCronJob` (`src/job/`) refreshes cache on a schedule.

**Metrics**: Prometheus metrics via `prom-client`, exposed by `MetricsComponent` and bootstrapped by `MetricsCollectorBooter`.

### Infrastructure Integrations

- **PostgreSQL** — primary datastore (`loopback-connector-postgresql`)
- **Redis 4.x** — session/cache store
- **Kafka (kafkajs)** — event streaming; also AWS MSK via `@aws-sdk/client-kafka`
- **AWS S3** — file storage (`@aws-sdk/client-s3`)
- **Auth0** — JWT issuer (`jwks-rsa`, `express-jwt`)
- **TIP (Telemetry IP)** — external provisioning/gateway service; routes configured via `TIP_AUTH_URL`, `TIP_PROV_URL`, `TIP_GATEWAY_URL` env vars
- **CGW (Cloud Gateway)** — external cloud gateway integration

### Global Utilities (`src/global/`)

- `constant.ts` — AUTH0 claim keys, TIP routes, scope levels, org hierarchy constants, alarm zones
- `permission.ts` — permission check helpers
- `errorcode.ts` / `errormessage.ts` — shared error definitions
- `kafka.ts` — Kafka topic/event constants

### Environment Configuration

The service is fully configured via environment variables (loaded by `dotenv`). Key vars include `SESSION_EXPIRY`, `TIP_AUTH_URL`, `TIP_PROV_URL`, `TIP_GATEWAY_URL`, and database/Redis/Kafka connection strings. See `src/datasources/` for datasource config and `src/index.ts` for startup initialization.

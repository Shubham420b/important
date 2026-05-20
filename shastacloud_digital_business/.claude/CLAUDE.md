# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

# shastacloud_digital_business — Claude context

Shasta's **support / ticketing service** (npm name: `support-service`).
LoopBack 4 + Node.js + TypeScript. Fronted by AWS API Gateway REST via VPC Link.

## Build / run

- `npm run build` — TypeScript compile (`lb-tsc`)
- `npm run build:watch` — watch mode during development
- `npm start` — rebuild and run compiled service
- `npm test` — rebuild, run mocha tests under `dist/__tests__`, then lint
- `npm run test:dev` — run tests without full rebuild (faster iteration: `lb-mocha dist/__tests__/**/*.js`)
- Single test file: `npx lb-mocha dist/__tests__/path/to/test.js` (after building)
- `npm run lint` / `npm run lint:fix`
- `npm run migrate` — run LoopBack schema migration (alter); `npm run migrate -- --rebuild` to drop and recreate
- `npm run openapi-spec` — regenerate OpenAPI spec to `public/`
- `npm run export-apis-spec` — export API spec (see `src/export-apis-spec.ts`)
- `npm run docker:build` / `docker:run`

## Local development

Copy `local.env` to set all required env vars (no `.env.example` exists; `local.env` is the reference). Set `KAFKA_CONSUMER_ENABLED=false` to skip Kafka consumer startup when brokers aren't available locally. The Swagger explorer runs at `http://localhost:5008/explorer` (default port 5008), protected by HTTP basic auth (`SWAGGER_USER` / `SWAGGER_PASSWORD`).

## Database migrations

Two separate systems — both must be kept in sync when changing schema:

1. **LoopBack schema migration** (`npm run migrate`) — alters or creates tables for the five core models (Organization, Identity, Ticket, Status, Venue). Use `--rebuild` only in dev; it drops and recreates tables.
2. **Liquibase changelogs** (`db/changelog/`) — SQL-based incremental migrations (`db.changelog-master.yaml` → `baseline.postgresql.sql` + numbered SQL files). These run in the deployment pipeline and are the authoritative schema record for production.

## Branch model

- `duplo-dev` — default PR target
- `release_4.2` — current release branch (production-track). Direct pushes are allowed here per team practice.
- Feature branches: `feature/release_X.Y/<topic>`

## Commit style

Conventional Commits (`fix:`, `feat:`, `chore:`, ...). **Do not add a `Co-Authored-By: Claude` trailer** — user preference.

## Application bootstrap

`src/application.ts` — `ShastaDigitalBusinessApplication` extends LoopBack's `BootMixin(ServiceMixin(RepositoryMixin(RestApplication)))`. Components are registered here; controllers are auto-discovered under `src/controllers/**/*.controller.ts`. `src/context/app-context.ts` loads and validates all env vars at startup (see `src/context/values.ts` for the full list); the app exits if required vars are missing.

## Service boundaries / integrations

| Concern | Where |
|---|---|
| Freshdesk API | `src/services/ticketapi.service.ts` (`callFreshDeskAPI`, `createTicket`, `getConversations`, `addNoteFromS3ByLocal`, …) |
| TIP gateway / device ops | `src/components/tip/` (REST API + FQDN resolver) |
| CGW (Cloud Gateway) | `src/components/cgw/`, `src/components/entity/` (abstracts TIP vs CGW under `entityHandler`) |
| S3 uploads | `src/components/aws/`, `s3ClientHandler.getPresignedUrl(...)` |
| Kafka identity sync | `src/components/kafka/message-processors/cloud-identity.processor.ts` — populates `identity` and `IdentityRolewithOrg` |
| Org service | **External** — this service does not own role info; fetch role-scoped user lists from org service API via `fetchMspAdmins()` in `src/services/validateorg.service.ts` |
| Auth | Auth0 JWT via `src/authentication/` (`@authenticate({strategy: 'auth0-jwt', options: {scopes: [...]}})`) |
| Permissions | `src/global/permission.ts` — scope-based (`4:ticket` = MANAGE, `1:ticket` = VIEW). Role names (`Platform-Admin`, `MSP-Admin`, `Business-Admin`) live in `src/global/constant.ts` → `LEVEL_TYPE` |
| Org hierarchy cache | `src/components/cache/` — `OrgCache` (LRU, singleton) caches `top_msp_id`/`orgDisplayName` from DB. `HierarchySession` (`src/services/hierarchysession.service.ts`) caches validated parent→child org relationships in-memory per process. |
| API client (inter-service) | `src/components/api-client/` — `APIClient` / `APIClientReq` used for cross-service calls (org service, etc.) |

## Controllers

The main external-facing logic lives in two large controllers:
- `src/controllers/updatedticket.controller.ts` — primary ticket CRUD, ASB upload, Freshdesk proxy
- `src/controllers/internal.ticket.controller.ts` — device/internal-facing endpoints (no auth on some routes)

Other controllers: `discrepancies.controller.ts`, `solution.controller.ts`, `ticket.export.controller.ts`, `webhook.controller.ts`.

## Kafka consumers

Message processors in `src/components/kafka/message-processors/` each handle one topic:
- `cloud-identity.processor.ts` — upserts `Identity` rows, reassigns orphaned tickets
- `cloud-organization.processor.ts` — syncs `Organization`
- `cloud-venue.processor.ts` — syncs `Venue`
- `cloud-session.processor.ts` — manages `HierarchySession`
- `cgw-cnc.processor.ts` — processes CGW command-and-control events

Processors are auto-booted by `MessageProcessorBooter` (`src/components/kafka/booters/`).

## ASB upload flow (CGW device → S3)

Two branches, chosen in `internal.ticket.controller.ts` / `updatedticket.controller.ts` based on firmware version:

1. **Newer firmware** (`firmwareVersion >= CGW_ASB_PUT_AP_VERSION | CGW_ASB_PUT_SWITCH_VERSION`): service issues an S3 presigned PUT URL (with `customUrl: true`, Fastly-rewritten); device PUTs directly to S3. No gateway involvement.
2. **Older firmware**: service gives device a callback URL `https://${API_GATEWAY_URL}/ticket/asb/upload/uuid?...`; device POSTs multipart to the gateway → VPC Link → `POST /ticket/asb/upload/{uuid}` (no `@authenticate`, multer memory storage, 500 MB multer limit but capped by gateway's 10 MB).

`uploadASB` handler is at `src/controllers/updatedticket.controller.ts:2778`.

**Known quirks (not yet fixed):**
- Outgoing device callback URL uses the literal string `"uuid"` as the path segment (not a generated UUID), so `cmd_history.uuid` always records `"uuid"`. Harmless today but not useful for correlation.

## Identity / role model

- `Identity` (`src/models/identity.model.ts`) — users synced from org service.
- `IdentityRolewithOrg` — junction table (org_id, identity_id). Populated by the Kafka `cloud-identity.processor.ts`; this service does **not** know role names per identity. For role-filtered user lists (e.g. "all MSP-Admins in org X") **call the org service**.
- Ticket (`src/models/ticket.model.ts`) has `requesterEmail`, `requesterName`, `identityId`, `orgId`. **No** assignee, watchers, or cc_emails columns today.

## Global types and constants

Global ambient types (`IdentityContext`, `CONSTANT`, `KAFKA`, `Util`, `ErrorCode`, `ErrorMessage`, etc.) are declared in `src/types/` (`.d.ts` files) and are available everywhere without imports. This is how controllers access `CONSTANT.LEVEL_TYPE`, `PERMISSION.TICKET.MANAGE`, etc. without explicit imports. Actual runtime values are exported from `src/global/constant.ts`, `src/global/permission.ts`, `src/global/util.ts`, etc. and are bound via LoopBack's DI or loaded globally in `src/index.ts`.

## Auth strategy details

Two strategies registered in `application.ts`:
- `JWTAuthenticationStrategy` — standard Auth0 JWT; extracts `orgId` and `permissions` from custom JWT claims (`http://shasta-cloud.net/orgId`, `http://shasta-cloud.net/permissions`).
- `CustomAuthenticationStrategy` — used for device/internal endpoints.

OpenAPI spec security is added via `SecuritySpecEnhancer` (`src/services/jwt-spec.enhancer.ts`): `BearerAuth` (JWT) and `sessionId` (API key header).

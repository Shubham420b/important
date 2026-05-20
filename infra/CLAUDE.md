# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is **infrastructure-service**, a Shasta Cloud backend microservice built on **LoopBack 4** (TypeScript). It manages network infrastructure — access points, profiles, networks, venues, organizations — and communicates with a Cloud Gateway (CGW) via Kafka for device configuration and status updates.

Keep your replies extremely concise and focus on conveying the key information. No unnecessary fluff, no long code snippets.

Before you start coding, ask clarifying questions until you are 95% confident you understand exactly what is needed. Do not make assumptions — surface ambiguities, edge cases, and unstated requirements as questions first.

Use the `git-committer` subagent (Agent tool, `subagent_type: "git-committer"`) for committing changes — it runs on Sonnet and follows the conventions in `.claude/skills/git-commit/SKILL.md`. Do not run manual `git commit` commands or invoke the git-commit skill inline.

## Build & Development Commands

```bash
npm run build          # Compile TypeScript (lb-tsc)
npm run build:watch    # Compile in watch mode
npm run rebuild        # Clean + build
npm run start          # Rebuild then start (node .)
npm run lint           # ESLint + Prettier check
npm run lint:fix       # Auto-fix lint/format issues
npm test               # Rebuild + run mocha tests + lint
npm run test:dev       # Run tests without full rebuild
```

- **Build output**: `dist/` directory (mirrors `src/`)
- **Test runner**: Mocha via `lb-mocha`, tests live in `src/__tests__/` and run from `dist/__tests__/`
- **Single test**: `npx lb-mocha --allow-console-logs "dist/__tests__/path/to/test.js"`
- **Linting**: ESLint config from `@loopback/eslint-config`, Prettier config from `@loopback/build`
- **Docker**: `npm run docker:build` then `npm run docker:run` (exposes port 5004)

## Architecture

### LoopBack 4 Application Structure

The app (`ShastacloudInfrastructureApplication`) uses LoopBack 4's mixin pattern: `BootMixin(ServiceMixin(RepositoryMixin(RestApplication)))`. All REST endpoints are served under `/api` base path.

### Startup Sequence (src/index.ts)

1. **AppContext.loadContext()** (`src/context/`) — must run first. Loads and validates environment variables from `.env` and `{NODE_ENV}.env` files. Missing required env vars cause immediate exit.
2. Global singletons are set (`PERMISSION`, `Util`, `ErrorCode`, `ErrorMessage`, `KAFKA`, `CONSTANT`, `faultHandler`, `bulkManager`).
3. Application boots, Kafka bootstrap brokers are loaded, and the REST server starts.

### Component System (src/components/)

Each component follows the LoopBack component pattern with `*.component.ts`, `keys.ts`, `config.ts`, `types.ts`, `services/`, and `providers/`. Components registered in `src/application.ts`:

- **CGW** — Cloud Gateway communication: request/response handling, request maps, site partition maps. Sends configuration commands to APs via Kafka topics.
- **Kafka** — Producer/consumer/admin handlers, message processor booter pattern. Processors in `message-processors/` handle incoming Kafka messages (venue events, infra status, sessions, CNC commands, organization events).
- **AWS** — S3 client and Kafka MSK client (bootstrap broker discovery).
- **API Client** — HTTP client for calling other Shasta microservices.
- **TIP** — TelecomInfraProject REST API integration.
- **Session** — Session state management with in-memory session map provider.
- **Entity** — Entity management bindings.
- **Cache** — In-memory caches for venues, orgs, infra models, network types.
- **MSP-FQDN** — Multi-tenant FQDN resolution.
- **PKI** — Certificate/PKI operations.
- **vStack** — vStack service integration.
- **Command History** — Tracks command execution history.
- **Util** — Shared utility services.

### Controllers (src/controllers/)

REST API controllers auto-booted from `src/controllers/` (must end in `.controller.ts`). Key domains: infrastructure, profiles, networks, venues, organizations, AP errors, config audit, block-client, S3 file management, inheritance.

### Key Patterns

- **CGW Request Flow**: Controllers build request payloads → CGW request handler (`src/components/cgw/services/cgw-request-handler.ts`) maps them to Kafka topics → messages sent via Kafka producer → responses handled by CGW response handler.
- **Kafka Message Processors**: Classes decorated with `@kafkaProcessor` in `src/components/kafka/message-processors/` are auto-discovered by `MessageProcessorBooter`. Each processor handles a specific Kafka topic/message type.
- **Global Utilities**: `src/global/` exports constants, error codes/messages, permissions, Kafka topic definitions, and utility functions. These are available globally via `global.*`.
- **Datagrid Services**: `src/services/datagrid/` provides flat-grid and field-selector services for network and profile data grid views.
- **Authentication**: JWT strategy (Auth0) and a custom authentication strategy registered in the application.
- **Environment Config**: All env vars are declared with validation rules in `src/context/values.ts`. The `AppContext` validates on startup — add new env vars there.

### Branching

- `duplo-prod` is the main branch
- Release branches follow the pattern `release_X.Y`
- Feature branches: `feature/release_X.Y/description`

## graphify

This project has a graphify knowledge graph at graphify-out/.

Rules:
- Before answering architecture or codebase questions, read graphify-out/GRAPH_REPORT.md for god nodes and community structure
- If graphify-out/wiki/index.md exists, navigate it instead of reading raw files
- For cross-module "how does X relate to Y" questions, prefer `graphify query "<question>"`, `graphify path "<A>" "<B>"`, or `graphify explain "<concept>"` over grep — these traverse the graph's EXTRACTED + INFERRED edges instead of scanning files
- After modifying code files in this session, run `graphify update .` to keep the graph current (AST-only, no API cost)

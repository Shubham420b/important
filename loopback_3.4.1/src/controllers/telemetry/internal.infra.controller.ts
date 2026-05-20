import {
    inject
} from "@loopback/core";

import {
    repository
} from "@loopback/repository";

import {
    post,
    Request,
    requestBody,
    RestBindings,
} from "@loopback/rest";

import {
    InfrastructureRepository,
} from "../../repositories";

import {
    BaseLogger
} from '../../logging';
import { authenticate, AuthenticationBindings } from "@loopback/authentication";


export class InternalInfraController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) private infrastructureRepository: InfrastructureRepository,
        @inject(RestBindings.Http.REQUEST) private req: Request,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'system'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post("/infra/ntp-status", {
        responses: {
            '200': {
                description: "Active infrastructure devices in the requested venues that currently have an NTP drift condition",
                content: {
                    "application/json": {
                        schema: {
                            title: "NtpDriftedInfraIdsResponse",
                            description: "Array of infrastructure IDs (`infra_item_id`) with `ntp_drifted = true` under the requested venues. Empty array if none.",
                            type: "array",
                            items: {
                                type: "number",
                                description: "Infrastructure ID (infra_item_id)"
                            }
                        },
                    },
                },
            },
            '400': {
                description: "Bad request - invalid request body",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        summary: "List infras with active NTP drift across the given venues",
        description: `Returns the IDs of active infrastructure devices, scoped to the supplied venues, that are currently flagged with an NTP drift condition (\`ntp_drifted = true\` on \`Infrastructure\`). Used by the firmware service during upgrade-schedule creation to surface a clock-drift warning on the UI.

**Purpose:**
Provides a lightweight server-to-server lookup so the firmware service can determine whether any device targeted by an upgrade schedule has a stale clock, without pulling the full infra-listing payload.

**Request Body:**
\`\`\`json
{ "venueIds": [1, 2, 3] }
\`\`\`
- \`venueIds\` (number[], required): Venue IDs to query. The firmware service is expected to expand "whole org" schedules into the corresponding venue list before calling.

**Behavior:**
- Returns only infras with \`is_active = true\` AND \`enabled = true\` AND \`real_infra = true\` AND \`ntp_drifted = true\` AND \`venue_id\` in the supplied list.
- An empty/missing \`venueIds\` returns \`[]\` without a database call.
- The flag is maintained on the \`Infrastructure\` table by the telemetry alarm-raise/clear path; this endpoint is read-only.

**Response:**
- Success: \`[infraItemId1, infraItemId2, ...]\` — empty array means no drift detected.

**Caller guidance:**
- Treat as a warning, not a gate: on timeout/error the firmware service should default to \`hasNtpIssues = false\` so a slow telemetry doesn't block schedule creation.

**Error Responses:**
- \`400\`: Malformed body (\`venueIds\` not an array of numbers).
- \`500\`: Database query errors or internal processing failures.`
    })
    async getNtpDriftedInfras(
        @requestBody({
            description: "Venue IDs to scope the NTP-drift lookup",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["venueIds"],
                        properties: {
                            venueIds: {
                                type: "array",
                                description: "Array of venue IDs",
                                items: { type: "number" }
                            }
                        }
                    }
                }
            }
        })
        body: { venueIds: number[] },
    ): Promise<number[] | undefined> {
        try {
            const venueIds = Array.isArray(body?.venueIds)
                ? body.venueIds.filter((v) => Number.isInteger(v) && v > 0)
                : [];

            if (venueIds.length === 0) {
                return [];
            }

            const rows = await this.infrastructureRepository.execute(
                `select infra_item_id from "Infrastructure" where is_active = true and enabled = true and real_infra = true and ntp_drifted = true and venue_id = any($1::int[])`,
                [venueIds],
            );

            return (rows || []).map((r: any) => r.infra_item_id);
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e)
        }
    }
}

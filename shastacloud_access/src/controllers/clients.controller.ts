import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { TmDbDataSource } from "../datasources"
import { BaseLogger } from "../logging"
import { OrgUtility, APCommandsService } from "../services"
import { post, response, param, tags } from "@loopback/rest"
import { clientMacPath } from "./properties"
import { orgIdPathProperty } from "../models"
import { CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWBindings } from "../components"

const MAC_REGEX = /^([0-9A-Fa-f]{2}:){5}[0-9A-Fa-f]{2}$/;

export class ClientsController extends BaseLogger {

    constructor(
        @inject('datasources.tm_db') private tmDataSource: TmDbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        @inject('services.ap-commands-service') private apCommandsService: APCommandsService,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.DEVICE.VIEW] }
    })
    @post('/access/organization/{id}/userdevice/{mac}/disconnect', {
        responses: {
            '200': {
                description: 'Client disconnected successfully',
            },
        },
        summary: "Disconnect a client device from the network",
        description: `Disconnects a specific client device from the network infrastructure by triggering a disconnect command to the access point.

**Purpose:**
- Disconnects a client device identified by MAC address from the network infrastructure

**Key Validations:**
- CGW (Cloud Gateway) must be enabled for the operation
- MAC address must match format \`XX:XX:XX:XX:XX:XX\` (hexadecimal pairs separated by colons)
- Organization ID must be valid and user must have access
- Client must be currently in \`connected\` status and associated with active infrastructure

**Path Parameters:**
- \`id\` - Organization ID number
- \`mac\` - Client MAC address to disconnect

**Response:**
- Returns success message when disconnect command is triggered successfully

**Behavior:**
- Queries \`device_realtime_clients_new\` table to locate the connected client
- Retrieves associated infrastructure details (\`infraItemId\`, \`siteId\`, \`venueId\`)
- Triggers disconnect command via AP Commands Service
- Logs disconnect action with requesting user details and infrastructure information

**Error Responses:**
- \`500\` - CGW is disabled or internal server error
- \`400\` - Invalid MAC address format
- \`404\` - Client not found, not currently connected, or not associated with the specified organization`,
    })
    @tags("APIs")
    async disconnectClient(
        @param(orgIdPathProperty) orgId: number,
        @param(clientMacPath) mac: string,
    ): Promise<any> {
        try {

            if (!this.CGW_ENABLED) {
                this.error(`disconnectClient: CGW is disabled. Cannot execute client disconnect commands for client mac: ${mac}`);
                Util.throwInternalError({ message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED });
            }

            // Validate MAC address format
            if (!mac || !MAC_REGEX.test(mac)) {
                Util.throwCustomError(400, ErrorMessage.INVALID_MAC_ADDRESS, ErrorCode.INVALID_MAC_ADDRESS);
            }

            await this.orgUtil.verifyParent(orgId);

            // Look up the client in the realtime clients table
            const clientRes: any = await this.tmDataSource.execute(
                `SELECT drcn.device_serial as "macAddress", drcn.org_id as "orgId", drcn.venue_id as "venueId", venue.site_id as "siteId", infra.infra_item_id as "infraItemId"
                 FROM device_realtime_clients_new drcn
                 INNER JOIN "Infrastructure" infra ON (infra.org_id = drcn.org_id AND infra.mac_address = drcn.device_serial AND infra.is_active = true)
                 INNER JOIN "Venue" venue ON (venue.venue_id = drcn.venue_id AND venue.is_active = true)
                 WHERE drcn.mac = $1
                   AND drcn.userdevice_status = 'connected' AND drcn.org_id = $2`,
                [mac, orgId]
            );

            if (!clientRes || clientRes.length === 0) {
                Util.throwCustomError(404, ErrorMessage.CLIENT_NOT_FOUND, ErrorCode.CLIENT_NOT_FOUND);
            }

            const { siteId, infraItemId, venueId, macAddress } = clientRes[0];

            // Trigger disconnect
            this.apCommandsService.clientDisconnectFromInfras([{macAddress, orgId, venueId, siteId, infraItemId}], null, mac, null, null, this.currentUser.email, this.currentUser.userName);

            this.info(`disconnectClient: Disconnect triggered for client ${macAddress} on infra ${infraItemId}`);
            return 'Client disconnect command executed successfully';
        } catch (error: any) {
            this.error(`disconnectClient: Error: ${error.message}`);
            Util.throwInternalError(error);
        }
    }
}

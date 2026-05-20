import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    del,
    get,
    HttpErrors,
    oas,
    param,
    post,
    put,
    requestBody,
    response,
    Response,
    RestBindings,
    SchemaObject,
    tags
} from "@loopback/rest";

import { BaseLogger } from "../logging";
import { CacheBindings, InfraModelCache } from '../components/cache';
import { OrgUtility, TelDataService, SwitchConfigService, APConfigService, StatisticsService, NetworkUtilService } from "../services";
import { TmDbDataSource, InfraDbDataSource } from '../datasources';
import { CATEGORY_AP, compareSpeedDuplex } from "../constants";
import { APIClientBindings, APIClientReq } from "../components";
import { ErrorMessage, ErrorCode, Util, PERMISSION } from "../global";


export class InfraConfigController extends BaseLogger {
    constructor(
        @inject('datasources.infra_db') public infraDataSource: InfraDbDataSource,
        @inject('datasources.tm_db') public tmDataSource: TmDbDataSource,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject("services.teldata-service") private telDataService: TelDataService,
        @inject("services.switchconfig-service") private switchConfigService: SwitchConfigService,
        @inject("services.apconfig-service") private apConfigService: APConfigService,
        @inject("services.statistics-service") private statisticsService: StatisticsService,
        @inject("services.network-util-service") private networkUtilService: NetworkUtilService,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
    }

    private extractNativeVLAN(portCfg: any, columns: string): number | null {
        if (!columns?.includes('Native VLAN')) return null;

        const vlanValue = portCfg?.vlan;
        const vlanProfileValue = portCfg?.vlanProfileValue;
        
        if (vlanValue && vlanValue !== 'inherit' && vlanValue !== 0) {
            return vlanValue;
        } else if (vlanProfileValue && vlanProfileValue !== 0) {
            return vlanProfileValue;
        }
        return null;
    }

    private extractTrunkVLAN(portCfg: any, columns: string): number[] | null {
        if (!columns?.includes('Trunk VLAN')) return null;

        const taggedVlans = portCfg?.taggedVlans;
        const taggedVlanProfileValue = portCfg?.taggedVlanProfileValue;
        
        // Helper function to convert VLAN ranges to primitive numbers
        const expandVlanRanges = (vlans: any[]): number[] => {
            const result: number[] = [];
            for (const vlan of vlans) {
                if (typeof vlan === 'number') {
                    // Already a primitive number
                    result.push(vlan);
                } else if (vlan && typeof vlan === 'object' && 'start' in vlan && 'end' in vlan) {
                    // Range object: expand {start: 10, end: 12} -> [10, 11, 12]
                    for (let i = vlan.start; i <= vlan.end; i++) {
                        result.push(i);
                    }
                } else if (typeof vlan === 'string') {
                    // String representation, try to parse as number
                    const parsed = parseInt(vlan, 10);
                    if (!isNaN(parsed)) {
                        result.push(parsed);
                    }
                }
            }
            return result.sort((a, b) => a - b);
        };
        
        if (taggedVlans && taggedVlans !== 'inherit' && Array.isArray(taggedVlans) && taggedVlans.length > 0) {
            return expandVlanRanges(taggedVlans);
        } else if (taggedVlanProfileValue && Array.isArray(taggedVlanProfileValue) && taggedVlanProfileValue.length > 0) {
            return expandVlanRanges(taggedVlanProfileValue);
        }
        return null;
    }

    private resetPortStats(port: any, columns: string[]) {
        const cols = columns.map(col => col.trim());
        if (cols.includes('TxPackets')) port.txPackets = 0;
        if (cols.includes('RxPackets')) port.rxPackets = 0;
        if (cols.includes('TxRate')) port.txRate = 0;
        if (cols.includes('RxRate')) port.rxRate = 0;
        if (cols.includes('TxTraffic')) port.txTraffic = 0;
        if (cols.includes('RxTraffic')) port.rxTraffic = 0;
        if (cols.includes('TxDrops')) port.txDropped = 0;
        if (cols.includes('RxDrops')) port.rxDropped = 0;
        if (cols.includes('TxError')) port.txError = 0;
        if (cols.includes('RxError')) port.rxError = 0;
        // if (cols.includes('PoE')) port.poe = 0;
        if (cols.includes('Traffic')) port.traffic = [];
        if (cols.includes('Errors')) port.errors = [];
        if (cols.includes('LoopDetection')) port.loopDetection = {};
    }

    private setWarningReason(port: any, actualSpeed: number, actualDuplex: string, expected: any) {
        const speedValue = expected.speed >= 1000
            ? `${expected.speed / 1000} Gbps`
            : `${expected.speed} Mbps`;

        if (actualSpeed < expected.speed && actualDuplex !== expected.duplex) {
            port.warningReason = `Operational speed is less than ${speedValue} and duplex is not ${expected.duplex}`;
        } else if (actualSpeed < expected.speed) {
            port.warningReason = `Operational speed is less than ${speedValue}`;
        } else if (actualDuplex !== expected.duplex) {
            port.warningReason = `Operational duplex is not ${expected.duplex}`;
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
    })
    @tags("APIs")
    @get("/infrastructure/{id}/ports", {
        responses: {
            '200': {
                description: "Get Statistics for AP Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                uplinkPort: { type: "object" },
                                downlinkPort: { type: "object" },
                            },
                        },
                    },
                },
            },
        },
        summary: "Retrieve port statistics for AP infrastructure",
        description: `Retrieves detailed port statistics and performance metrics for an Access Point (AP) infrastructure device.

**Purpose:**
- Fetches uplink and downlink port statistics including traffic, errors, speed, and VLAN configuration for AP devices

**Key Validations:**
- Infrastructure ID (\`id\`) must be a valid positive integer
- User must have access to the venue containing the infrastructure
- Infrastructure must exist and be active

**Path Parameters:**
- \`id\` - Infrastructure item ID (infraItemId)

**Query Parameters:**
- \`columns\` - Comma-separated list of columns to include: \`Status\`, \`Traffic\`, \`Errors\`, \`Speed\`, \`Native VLAN\`, \`Trunk VLAN\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\`, \`Connected To\`, \`Notes\` (default: \`Port, Status\`)
- \`filter\` - Filter results by port status: \`All\`, \`Connected\`, \`Errors\` (default: \`All\`)
- \`search\` - Search filter by port name
- \`order\` - Sort order: \`ASC\` or \`DESC\` (default: \`ASC\`)
- \`orderBy\` - Field to sort by: \`Port\`, \`Status\`, \`Speed\`, \`Native VLAN\`, \`Trunk VLAN\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\` (default: \`Port\`)
- \`getCount\` - Include filter counts in response (default: \`false\`)
- \`interval\` - Time interval for statistics in minutes: \`5\`, \`30\`, \`60\`, \`1440\` (default: \`5\`)

**Response:**
- Returns object with \`uplinkPort\` and \`downlinkPort\` containing port statistics based on requested columns

**Behavior:**
- Defaults to showing \`Port\` and \`Status\` columns if no columns specified
- Filters and sorts results based on query parameters
- Retrieves telemetry data for the specified time interval

**Error Responses:**
- \`400\` - Invalid infrastructure ID or query parameters
- \`403\` - User does not have access to the venue
- \`404\` - Infrastructure not found
- \`500\` - Internal server error`,
    })
    async getAPStatistics(
        @param.path.number("id", {
            description: "infraItemId",
            schema: { type: 'integer', minimum: 1 }
        }) id: number,

        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma separated [Status, Traffic, Errors, Speed, Native VLAN, Trunk VLAN, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate, Connected To, Notes ]',
            schema: { type: 'string' },
        })
        columns: string,

        @param({
            name: 'filter',
            in: 'query',
            description: 'filter',
            schema: { type: 'string', enum: ['All', 'Connected', 'Errors'], default: 'All' },
        })
        filter: string,

        @param({
            name: 'search',
            in: 'query',
            description: 'Search by port name',
            schema: { type: 'string' },
        })
        search?: string,

        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order?: string,

        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate'] },
        })
        orderBy?: string,

        @param({
            name: 'getCount',
            in: 'query',
            description: 'Get filter count',
            schema: { type: 'boolean', default: false },
        })
        getCount?: boolean,

        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5,30,60,1440]',
            schema: { type: 'number', enum: [5, 30, 60, 1440], default: 5 },
        })
        interval?: number,

    ) {

        const identId = this.currentUser?.identityId;

        try {
            columns = columns ? columns : 'Port, Status';
            orderBy = orderBy ? orderBy : 'Port';
            order = order ? order : 'ASC';
            filter = filter ? filter : 'All';
            search = search ? search.trim().toLowerCase() : search
            getCount = getCount ? getCount : false;

            this.info(`Params => id: ${id}`);
            let finalResponse = await this.statisticsService.getAPStatisticsData({
              id, columns, filter, interval, search, orderBy, order, getCount, identId, validationRequired: true
            });

            return finalResponse;

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
    })
    @tags("APIs")
    @get("/infrastructure/{id}/switchstatistics", {
        responses: {
            '200': {
                description: "Get TIP Statistics of Switch Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "SwitchDetails",
                            description: "Switch Infrastructure Details",
                            type: "object",
                            properties: {
                                publicIp: {
                                    type: "string",
                                },
                                EthernetStatus: {
                                    type: "object",
                                },
                                devices: {
                                    type: "object",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Retrieve port statistics for switch infrastructure",
        description: `Retrieves detailed port-level statistics and configuration for a network switch infrastructure device.

**Purpose:**
- Fetches comprehensive switch port statistics including traffic, errors, PoE usage, speed, VLAN configuration, and connected devices

**Key Validations:**
- Infrastructure ID (\`id\`) must be a valid positive integer
- User must have access to the venue containing the infrastructure
- Infrastructure must exist, be active, and be a switch device

**Path Parameters:**
- \`id\` - Infrastructure item ID (infraItemId)

**Query Parameters:**
- \`columns\` - Comma-separated list of columns: \`Status\`, \`Traffic\`, \`Errors\`, \`Speed\`, \`LoopDetection\`, \`Native VLAN\`, \`Trunk VLAN\`, \`PoE\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\`, \`Connected To\`, \`Notes\` (default: \`Port,Status\`)
- \`filter\` - Filter ports by: \`All\`, \`Connected\`, \`POE\`, \`Errors\` (default: \`All\`)
- \`interval\` - Time interval for statistics in minutes: \`5\`, \`30\`, \`60\`, \`1440\` (default: \`5\`)
- \`search\` - Search filter by port name
- \`order\` - Sort order: \`ASC\` or \`DESC\` (default: \`ASC\`)
- \`orderBy\` - Field to sort by: \`Port\`, \`Status\`, \`Speed\`, \`Native VLAN\`, \`Trunk VLAN\`, \`PoE\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\` (default: \`Port\`)
- \`getCount\` - Include filter counts in response (default: \`false\`)

**Response:**
- Returns object with switch details including \`publicIp\`, \`EthernetStatus\` per port, and connected \`devices\`

**Behavior:**
- Retrieves port configuration and real-time telemetry data
- Applies filtering based on port status, PoE usage, or error conditions
- Supports sorting and searching across all port attributes
- Includes LLDP peer information when \`Connected To\` column is requested

**Error Responses:**
- \`400\` - Invalid infrastructure ID or query parameters
- \`403\` - User does not have access to the venue
- \`404\` - Infrastructure not found or not a switch device
- \`500\` - Internal server error`,
    })
    async getInfrastructureSwitchStatistics(
        @param.path.number("id", {
            description: "infraItemId",
            schema: { type: 'integer', minimum: 1 }
        }) id: number,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, LoopDetection, Native VLAN, Trunk VLAN, PoE, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate, Connected To, Notes ]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'filter',
            schema: { type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All' },
        })
        filter: string,

        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5,30,60,1440]',
            schema: { type: 'number', enum: [5, 30, 60, 1440], default: 5 },
        })
        interval?: number,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by port name',
            schema: { type: 'string' },
        })
        search?: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order?: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate'] },
        })
        orderBy?: string,
        @param({
            name: 'getCount',
            in: 'query',
            description: 'Get filter count',
            schema: { type: 'boolean', default: false },
        })
        getCount?: boolean
    ): Promise<Object | undefined> {

        const identId = this.currentUser?.identityId;

        try {
            columns = columns ? columns : 'Port,Status';
            filter = filter ? filter : 'All';
            search = search ? search.trim().toLowerCase() : search
            orderBy = orderBy ? orderBy : 'Port';
            order = order ? order : 'ASC';
            getCount = getCount ? getCount : false;

            this.info(`Params => id: ${id}`);

            let finalResponse = await this.statisticsService.getSwitchStatisticsData({
              id, columns, filter, interval, search, orderBy, order, getCount, identId, validationRequired: true
            });

            return finalResponse;
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VSTACK.VIEW] }
    })
    @tags("APIs")
    @get('/venues/{id}/vstack/port-statistics', {
        responses: {
            '200': {
                description: 'Get switch statistics for switches in a vstack venue',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueSwitchStatistics',
                            description: 'Get switch statistics for switches in a vstack venue',
                            type: 'object',
                            properties: {
                                statistics: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: {
                                            infraItemId: { type: 'number' },
                                            infraName: { type: 'string' },
                                            infraCategory: { type: 'number' },
                                            infraTypeId: { type: 'number' },
                                            model: { type: 'string' },
                                            type: { type: 'string' },
                                            status: { type: 'string' },
                                            perPort: {
                                                type: 'object',
                                                properties: {
                                                    key: { type: 'string' },
                                                    status: { type: 'string' },
                                                    speed: { type: 'number' },
                                                    duplex: { type: 'string' },
                                                    name: { type: 'string' },
                                                    portNumber: { type: 'number' },
                                                    nativeVLAN: { type: 'number' },
                                                    trunkVLAN: { type: 'string' },
                                                    isUplinkPort: { type: 'boolean' },
                                                    poe: { type: 'number' },
                                                    txPackets: { type: 'number' },
                                                    rxPackets: { type: 'number' },
                                                    txRate: { type: 'number' },
                                                    rxRate: { type: 'number' },
                                                    traffic: { type: 'array', items: { type: 'object' } },
                                                    errors: { type: 'array', items: { type: 'object' } },
                                                    devices: { type: 'object' },
                                                    downstream: { type: 'object' },
                                                    notes: { type: 'string' },
                                                }
                                            }
                                        }
                                    }
                                },
                                count: {
                                    type: 'object',
                                    properties: {
                                        All: { type: 'number' },
                                        Connected: { type: 'number' },
                                        POE: { type: 'number' },
                                        Errors: { type: 'number' }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        summary: "Retrieve aggregated port statistics for all switches in a vStack venue",
        description: `Retrieves comprehensive port-level statistics for all switches within a vStack venue, including child venues.

**Purpose:**
- Aggregates and returns port statistics across all active switches in a vStack venue and its children
- Provides unified view of network port status, traffic, errors, and configuration across the venue

**Key Validations:**
- Venue ID must be valid and active
- Venue must be configured as a vStack venue (\`vstack\` flag set to \`true\`)
- User must have access to the organization owning the venue
- Only online, active, and enabled switch infrastructure is included

**Path Parameters:**
- \`id\` - Venue ID for which to fetch vStack switch statistics

**Query Parameters:**
- \`columns\` - Comma-separated columns: \`Status\`, \`Traffic\`, \`Errors\`, \`Speed\`, \`LoopDetection\`, \`Native VLAN\`, \`Trunk VLAN\`, \`PoE\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\`, \`Connected To\`, \`Notes\` (default: \`Port,Status\`)
- \`filter\` - Filter ports by: \`All\`, \`Connected\`, \`POE\`, \`Errors\` (default: \`All\`)
- \`interval\` - Time interval for statistics in minutes: \`5\`, \`30\`, \`60\`, \`1440\` (default: \`5\`)
- \`search\` - Search by port name or number (supports numeric and text search)
- \`order\` - Sort order: \`ASC\` or \`DESC\` (default: \`ASC\`)
- \`orderBy\` - Sort field: \`Switch\`, \`Port\`, \`Status\`, \`Speed\`, \`Native VLAN\`, \`Trunk VLAN\`, \`PoE\`, \`TxPackets\`, \`RxPackets\`, \`TxTraffic\`, \`RxTraffic\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\` (default: \`Switch\`)
- \`getCount\` - Include filter counts (\`All\`, \`Connected\`, \`POE\`, \`Errors\`) in response (default: \`false\`)

**Response:**
- Returns \`statistics\` array with per-switch, per-port details including infrastructure info, port configuration, and telemetry
- Optional \`count\` object with aggregated filter counts when \`getCount=true\`

**Behavior:**
- Fetches all switches from venue and child venues
- Retrieves port configuration and telemetry data in parallel for performance
- Applies ethernet configuration to determine port status (\`Connected\`, \`Disconnected\`, \`Blocked\`, \`Warning\`)
- Expands VLAN ranges into individual VLAN numbers for \`Trunk VLAN\`
- Includes LLDP peer information for upstream and downstream connections
- Returns empty array if no online switches found in venue

**Error Responses:**
- \`400\` - Venue is not a vStack venue
- \`403\` - User does not have access to the organization
- \`404\` - Venue not found
- \`500\` - Internal server error`,
    })
    async getVenueSwitchStatistics(
        @param.path.number('id', { description: 'Venue ID that needs to be fetched' }) venue_id: number,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, LoopDetection, Native VLAN, Trunk VLAN, PoE, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate, Connected To, Notes ]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'filter',
            schema: { type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All' },
        })
        filter: string,

        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5,30,60,1440]',
            schema: { type: 'number', enum: [5, 30, 60, 1440], default: 5 },
        })
        interval?: number,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by port name',
            schema: { type: 'string' },
        })
        search?: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order?: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Switch', 'Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate'] },
        })
        orderBy?: string,
        @param({
            name: 'getCount',
            in: 'query',
            description: 'Get filter count',
            schema: { type: 'boolean', default: false },
        })
        getCount?: boolean
    ): Promise<any> {

        try {

            columns = columns ? columns : 'Port,Status';
            filter = filter ? filter : 'All';
            search = search ? search.trim().toLowerCase() : search
            orderBy = orderBy ? orderBy : 'Switch';
            order = order ? order : 'ASC';
            getCount = getCount ? getCount : false;

            this.info(`Getting venue switch statistics for venue ID: ${venue_id}`);

            const venueQuery = `select org_id, vstack from "Venue" where venue_id = $1 AND is_active = true`;
            const venueResult = await this.tmDataSource.execute(venueQuery, [venue_id]);

            if (!venueResult || venueResult.length === 0) {
                this.error(`Venue ID: ${venue_id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                );
            }

            if (!venueResult[0].vstack) {
                this.error(`Venue ID: ${venue_id} is not a vStack venue`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.VENUE_NOT_VSTACK,
                    ErrorCode.VENUE_NOT_VSTACK,
                );
            }

            let org_id = venueResult[0].org_id;
            const validateOrg = await this.orgUtil.verifyParent(org_id);

            /** -----------------------------------------------------------
             * 1. GET ALL ACTIVE SWITCHES IN VENUE
             * ------------------------------------------------------------*/
            const switchesQuery = `
        WITH venue_list as (
            select unnest(children) as venue_id from public."Venue" where venue_id = $1 and is_active = true
            union
            select $2 as venue_id
        )
        SELECT 
          i.infra_item_id as "infraItemId", 
          i.infra_display_name as "infraName",
          i.infra_type_id as "infraTypeId", 
          i.mac_address as "macAddress",
          i.org_id as "orgId",
          i.venue_id as "venueId",
          i.configuration,
          i.switch_profile_id as "switchProfileId",
          i.infra_category as "infraCategory",
          case when i.status = 'ONLINE' then 'connected' else i.status end,
          it.infra_type as model,
          it.type as type
        FROM "Infrastructure" i join "InfraType" it
        on i.infra_type_id = it.infra_type_id
        WHERE i.venue_id in (select venue_id from venue_list)
          AND i.is_active = true
          AND i.enabled = true
          AND i.infra_category = 2
          AND i.real_infra = true
          AND i.status = 'ONLINE'
      `;

            const switches = await this.infraDataSource.execute(switchesQuery, [venue_id, venue_id]);

            this.info(`Found ${switches.length} switches for venue ${venue_id}`);

            if (!switches.length) {
                this.warn(`No switches found for venue ${venue_id} - returning empty statistics`);
                return { statistics: [], count: { All: 0, Connected: 0, POE: 0, Errors: 0 } };
            }

            // Filter out switches without MAC addresses
            const validSwitches = switches.filter((sw: any) => sw.macAddress);
            this.info(`Valid switches with MAC addresses: ${validSwitches.length}/${switches.length}`);

            if (!validSwitches.length) {
                this.warn(`No switches with MAC addresses found for venue ${venue_id}`);
                return { statistics: [], count: { All: 0, Connected: 0, POE: 0, Errors: 0 } };
            }

            /** -----------------------------------------------------------
             * 2. FETCH CONFIG FOR ALL SWITCHES IN PARALLEL
             * ------------------------------------------------------------*/
            const configPromises = validSwitches.map(async (sw: any) => {
                const identId = this.currentUser?.identityId;
                
                let portsConfig = {} as any;
                const mapInheritValue = (link: any) => {
                    let inheritValue = {} as any;
                    for (const key in link) {
                        inheritValue[key + 'ProfileValue'] = link[key];
                    }
                    return inheritValue;
                }
                const wiredPortList = await this.infraDataSource.execute(`with res as(select wp.*,wpn.network_id from "WiredPorts" wp
                    left join "WiredPortNetworkMapping" wpn on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                    where wp.infra_item_id = $1)
                    select res.infra_item_id as "infraItemId", res.port_id as "portId",res.port_config as "portConfig",res.port_name as "portName", res.notes as "notes",
                    net.network_service_type as "networkServiceType",
                    coalesce(configuration -> 'wired' -> 'settings' -> 'link','{}'::json) as link,
					coalesce(configuration -> 'wired' -> 'settings' -> 'poe','{}'::json) as poe,
					coalesce(configuration -> 'wired' -> 'settings' -> 'lldp','{}'::json) as lldp,
					coalesce(configuration -> 'wired' -> 'settings' -> 'voiceVlan','{}'::json) as "voiceVlan",
					coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'trustedPort')::boolean,false) as "trustedPort",
					coalesce(configuration -> 'wired' -> 'securitySettings' -> 'bpduGuard','{}'::json) as "bpduGuard",
			        coalesce(configuration -> 'wired' -> 'securitySettings' -> 'stormControl','{}'::json) as "stormControl",
					coalesce(configuration -> 'general' -> 'taggedVlan','[]'::json) as "taggedVlan",
			        coalesce(configuration -> 'general' -> 'untaggedVlan',null) as vlan
                    from res
                    left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                    order by port_id asc`, [sw.infraItemId])

                // Generate auto VLANs for built-in networks
                const builtInTypesPresent = new Set<string>();
                for (const p of (wiredPortList as any[])) {
                    if ((p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK')
                        && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0) {
                        builtInTypesPresent.add(p.networkServiceType);
                    }
                }
                const autoVlanByType = new Map<string, Array<{start: number, end: number}>>();
                for (const t of builtInTypesPresent) {
                    autoVlanByType.set(t, await this.networkUtilService.generateAutoVlanForBuiltIn(sw.orgId, t, identId, ''));
                }

                const ports = wiredPortList.map((p: any) => {
                    const isBuiltIn = p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK';
                    const useAutoVlan = isBuiltIn && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0;
                    const taggedVlan = useAutoVlan ? (autoVlanByType.get(p.networkServiceType) ?? p.taggedVlan) : p.taggedVlan;
                    return {
                        portId: p.portId,
                        portName: p.portName,
                        portConfig: {...p.portConfig,...mapInheritValue({...p.link, poe:p.poe, lldp:p.lldp, voiceVlan:p.voiceVlan, trustedPort:p.trustedPort, bpduGuard:p.bpduGuard, stormControl:p.stormControl, taggedVlan:taggedVlan, vlan:p.vlan})},
                        notes: p.notes
                    }
                })
                const { mapIdtoName } = this.switchConfigService.getPortMapping(wiredPortList, sw.infraCategory);
                if (wiredPortList.length > 0) {
                    portsConfig = ports.reduce((acc: any, p: any) => {
                        const key = mapIdtoName[p.portId];
                        acc[key] = {
                            ...p.portConfig,
                            name: "",
                            notes: p.notes ?? null 
                        };
                        return acc;
                    }, {});
                }
                
                return portsConfig;
            });

            const mergedConfigs = await Promise.all(configPromises);

            /** -----------------------------------------------------------
             * 3. FETCH TELEMETRY FOR ALL SWITCHES IN PARALLEL
             * ------------------------------------------------------------*/
            const telemetryPromises = validSwitches.map(async (sw: any) =>
                this.telDataService.getTelData({
                    macAddress: sw.macAddress,
                    orgId: sw.orgId,
                    ...(interval && { interval }),
                    columns,
                }),
            );

            const telemetryList = await Promise.all(telemetryPromises);

            /** -----------------------------------------------------------
             * 4. BUILD FLAT PORT ROWS
             * ------------------------------------------------------------*/
            const allPortRows: any[] = [];

            for (let i = 0; i < switches.length; i++) {
                const sw = switches[i];
                const config = mergedConfigs[i];
                const telemetry = telemetryList[i];

                // Access portsConfiguration object, not ports array
                const portsConfig = config || {};
                const portsTelemetry = telemetry?.portsData || [];

                const teleMap = new Map<string, any>();
                portsTelemetry.forEach((p: any) => teleMap.set(p.port, p));

                // Iterate through the port configuration object keys
                for (const key in portsConfig) {
                    const portCfg = portsConfig[key];
                    const tele = teleMap.get(key.toLowerCase()) || {};

                    // Get link state info for this specific port from telemetry.linkState.upstream
                    let portLinkState: any = null;
                    let portStatus = 'Disconnected';
                    let portSpeed = null;
                    let portDuplex = null;

                    if (telemetry?.linkState?.upstream?.[key]) {
                        portLinkState = telemetry.linkState.upstream[key];
                        portStatus = portLinkState.carrier ? 'Connected' : 'Disconnected';
                        portSpeed = portLinkState.speed;
                        portDuplex = portLinkState.duplex;
                    }

                    // Extract SFP/transceiver information
                    let sfpInfo = {};
                    if (portLinkState?.['transceiver-info']) {
                        const sfpData = portLinkState['transceiver-info'];
                        sfpInfo = {
                            vendorName: sfpData['vendor-name'] || '',
                            partNumber: sfpData['part-number'] || 0,
                            temperature: sfpData['temperature'] ? parseFloat(parseFloat(sfpData['temperature']).toFixed(2)) : 0,
                            rxPower: sfpData['rx-optical-power'] ? parseFloat(parseFloat(sfpData['rx-optical-power']).toFixed(2)) : 0,
                            txPower: sfpData['tx-optical-power'] ? parseFloat(parseFloat(sfpData['tx-optical-power']).toFixed(2)) : 0
                        };
                    }

                    // Get LLDP peer info for this port
                    let portDevices = {};
                    let portDownstream = {};

                    if (telemetry?.lldpPeers?.upstream?.[key]) {
                        portDevices = telemetry.lldpPeers.upstream[key];
                    }

                    if (telemetry?.lldpPeers?.downstream?.[key]) {
                        portDownstream = telemetry.lldpPeers.downstream[key];
                    }

                    // Build the perPort object with conditional fields based on columns parameter
                    const perPort: any = {
                        key,
                        portNumber: parseInt(key.replace('Ethernet', '')) + 1,
                        name: portCfg?.name ?? null,
                    };

                    if (columns?.includes('Notes')) {
                        perPort.notes = portCfg?.notes ?? null;
                    }

                    if (columns?.includes('Status') || filter === 'Connected') { perPort.status = portStatus; }

                    perPort.speed = portSpeed ?? portCfg?.speed ?? null;
                    perPort.duplex = portDuplex ?? null;
                    perPort.isUplinkPort = tele?.isUplinkPort ?? false;

                    if (columns?.includes('Native VLAN')) { perPort.nativeVLAN = this.extractNativeVLAN(portCfg, columns) }
                    if (columns?.includes('Trunk VLAN')) { perPort.trunkVLAN = this.extractTrunkVLAN(portCfg, columns) }
                    if (columns?.includes('PoE') || filter === 'POE') { perPort.poe = parseFloat(tele?.PoE || '0') }
                    if (columns?.includes('TxTraffic')) { perPort.txTraffic = parseInt(tele?.txTraffic || '0') }
                    if (columns?.includes('RxTraffic')) { perPort.rxTraffic = parseInt(tele?.rxTraffic || '0') }
                    if (columns?.includes('TxDrops') || filter === 'Errors') { perPort.txDropped = parseInt(tele?.txDropped || '0') }
                    if (columns?.includes('RxDrops') || filter === 'Errors') { perPort.rxDropped = parseInt(tele?.rxDropped || '0') }
                    if (columns?.includes('TxError') || filter === 'Errors') { perPort.txError = parseInt(tele?.txError || '0') }
                    if (columns?.includes('RxError') || filter === 'Errors') { perPort.rxError = parseInt(tele?.rxError || '0') }
                    if (columns?.includes('TxPackets')) { perPort.txPackets = parseInt(tele?.txPackets || '0') }
                    if (columns?.includes('RxPackets')) { perPort.rxPackets = parseInt(tele?.rxPackets || '0') }
                    if (columns?.includes('TxRate')) { perPort.txRate = tele?.txRate ?? null }
                    if (columns?.includes('RxRate')) { perPort.rxRate = tele?.rxRate ?? null }
                    if (columns?.includes('Traffic')) { perPort.traffic = tele?.traffic ?? null }
                    if (columns?.includes('Errors')) { perPort.errors = tele?.errors ?? null }
                    if (columns?.includes('LoopDetection')) { perPort.loopDetection = tele?.loopDetection ?? null }
                    if (columns?.includes('Connected To')) { perPort.connectedTo = tele?.connectedTo ?? null }
                    if (Object.keys(sfpInfo).length > 0) { Object.assign(perPort, sfpInfo) }

                    perPort.devices = portDevices;
                    perPort.downstream = portDownstream;

                    const singleRow = {
                        infraItemId: sw.infraItemId,
                        infraName: sw.infraName,
                        infraCategory: sw.infraCategory,
                        infraTypeId: sw.infraTypeId,
                        model: sw.model,
                        type: sw.type,
                        status: sw.status,
                        perPort,
                    };

                    allPortRows.push(singleRow);
                }
            }

            /** -----------------------------------------------------------
             * 4.5. PROCESS ETHERNET CONFIGURATION AND STATUS WARNINGS
             * ------------------------------------------------------------*/
            for (let i = 0; i < validSwitches.length; i++) {
                const sw = validSwitches[i];
                const conf = sw.configuration;

                // Get uplink ports for this switch type
                let infraTypeRes = await this.infraDataSource.execute(
                    `select * from "InfraType" where infra_type_id = $1`,
                    [sw.infraTypeId]
                );
                let uplinkPorts: number[] = [];
                let uplinkData = infraTypeRes?.[0]?.ports?.Uplink;
                uplinkData?.forEach((port: any) => {
                    uplinkPorts.push(port.portNumber);
                });

                // Process ethernet configuration for warning status
                if (conf?.ethernet) {
                    const columnList = columns?.split(',') || [];

                    conf.ethernet.forEach((eth: any) => {
                        const ethName = eth['select-ports'][0];
                        const ethEnabled = eth.enabled;
                        const ethSpeed = eth.speed ?? 'Auto';
                        const ethDuplex = eth.duplex ?? 'Auto';

                        const matchingRows = allPortRows.filter(
                            row => row.infraItemId === sw.infraItemId && row.perPort.key === ethName
                        );

                        matchingRows.forEach(row => {
                            const port = row.perPort;

                            console.log(`Processing port ${ethName} on switch ${sw.infraItemId}: Enabled=${ethEnabled}, Speed=${ethSpeed}, Duplex=${ethDuplex}, Current Status=${port.status}, Speed=${port.speed}, Duplex=${port.duplex}, uplinkIncludes=${!uplinkPorts?.includes(port.portNumber)}, uplinkPorts=${uplinkPorts}`);

                            if (ethEnabled == false) {
                                port.status = "Blocked";
                                this.resetPortStats(port, columnList);
                            } else if (port.status == "Disconnected") {
                                port.status = "Disconnected";
                                this.resetPortStats(port, columnList);
                            } else if (ethSpeed == "Auto") {
                                if (
                                    port.status == "Connected" &&
                                    (port.speed < compareSpeedDuplex.speed ||
                                        port.duplex != compareSpeedDuplex.duplex)
                                    && !uplinkPorts?.includes(port.portNumber)
                                ) {
                                    port.status = "Warning";
                                    let speedValue = `${compareSpeedDuplex.speed / 1000} Gbps`
                                    if (compareSpeedDuplex.speed < 1000) {
                                        speedValue = `${compareSpeedDuplex.speed} Mbps`
                                    }
                                    if (port.speed < compareSpeedDuplex.speed && port.duplex != compareSpeedDuplex.duplex) {
                                        port['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${compareSpeedDuplex.duplex}`
                                    } else if (port.speed < compareSpeedDuplex.speed) {
                                        port['warningReason'] = `Operational speed is less than ${speedValue}`
                                    } else if (port.duplex != compareSpeedDuplex.duplex) {
                                        port['warningReason'] = `Operational duplex is not ${compareSpeedDuplex.duplex}`
                                    }
                                } else {
                                    port.status = "Connected";
                                }
                            } else if (
                                port.status == "Connected" &&
                                (port.speed < ethSpeed ||
                                    port.duplex != ethDuplex)
                                && !uplinkPorts?.includes(port.portNumber)
                            ) {
                                port.status = "Warning";
                                let speedValue = `${ethSpeed / 1000} Gbps`
                                if (ethSpeed < 1000) {
                                    speedValue = `${ethSpeed} Mbps`
                                }
                                if (port.speed < ethSpeed && port.duplex != ethDuplex) {
                                    port['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${ethDuplex}`
                                } else if (port.speed < ethSpeed) {
                                    port['warningReason'] = `Operational speed is less than ${speedValue}`
                                } else if (port.duplex != ethDuplex) {
                                    port['warningReason'] = `Operational duplex is not ${ethDuplex}`
                                }
                            } else {
                                port.status = "Connected";
                            }

                            // if (!interval && port.status == "Disconnected") {
                            //     port.poe = 0;
                            // }
                            
                            if(port.poe == null) {
                                port.poe = 0;
                            }
                        });
                    });
                }
            }

            /** -----------------------------------------------------------
             * 5. APPLY FILTERS (Connected, POE, Errors)
             * ------------------------------------------------------------*/
            let filteredRows = allPortRows;

            if (filter && filter !== 'All') {
                const f = filter.toLowerCase();

                if (f === 'connected') {
                    filteredRows = filteredRows.filter(
                        it => it.perPort.status?.toLowerCase() === 'connected',
                    );
                } else if (f === 'poe') {
                    filteredRows = filteredRows.filter(it => (it.perPort.poe ?? 0) > 0);
                } else if (f === 'errors') {
                    filteredRows = filteredRows.filter(
                        it =>
                            (it.perPort.errors?.some((e: any) => e.tx_error > 0 || e.rx_error > 0) ??
                                false) ||
                            (it.perPort.txError ?? 0) > 0 ||
                            (it.perPort.rxError ?? 0) > 0 ||
                            (it.perPort.txDropped ?? 0) > 0 ||
                            (it.perPort.rxDropped ?? 0) > 0,
                    );
                }
            }

            /** -----------------------------------------------------------
             * 6. APPLY SEARCH
             * ------------------------------------------------------------*/
            if (search) {
                const q = search.toLowerCase();
                const isNumericSearch = /^\d+$/.test(search);
                const searchNumber = parseInt(search, 10);

                // Sort by port number for consistent numeric search behavior
                filteredRows.sort((a, b) => {
                    const numA = a.perPort?.portNumber ?? 0;
                    const numB = b.perPort?.portNumber ?? 0;
                    return numA - numB;
                });

                let foundNext = false;
                filteredRows = filteredRows.filter(it => {
                    const portName = it.perPort.name?.toLowerCase();
                    const portNumber = it.perPort.portNumber;
                    const infraName = it.infraName?.toLowerCase();

                    if (isNumericSearch) {
                        // Numeric search: match port name, port number, or next higher port number
                        if (portName && portName.includes(search)) {
                            return true;
                        }

                        if (portNumber !== null) {
                            if (portNumber === searchNumber || (!foundNext && portNumber > searchNumber)) {
                                foundNext = true;
                                return true;
                            }
                        }

                        return false;
                    } else {
                        // Text search: match port name, infrastructure name
                        return (
                            (portName && portName.includes(q)) ||
                            (infraName && infraName.includes(q))
                        );
                    }
                });
            }

            /** -----------------------------------------------------------
             * 7. APPLY SORTING
             * ------------------------------------------------------------*/
            if (orderBy) {
                filteredRows.sort((a, b) => {
                    const getValue = (row: any, field: string) => {
                        switch (field.toLowerCase()) {
                            case 'port':
                                return row.perPort?.portNumber ?? null;
                            case 'switch':
                            case 'infraname':
                                return row.infraName ?? null;
                            case 'speed':
                                return row.perPort?.speed ?? null;
                            case 'status':
                                return row.perPort?.status ?? null;
                            case 'native vlan':
                                return row.perPort?.nativeVLAN ?? null;
                            case 'trunk vlan':
                                return row.perPort?.trunkVLAN ?? null;
                            case 'poe':
                                return row.perPort?.poe ?? null;
                            case 'txpackets':
                                return row.perPort?.txPackets ?? null;
                            case 'rxpackets':
                                return row.perPort?.rxPackets ?? null;
                            case 'txtraffic':
                                return row.perPort?.txTraffic ?? null;
                            case 'rxtraffic':
                                return row.perPort?.rxTraffic ?? null;
                            case 'txdrops':
                                return row.perPort?.txDropped ?? null;
                            case 'rxdrops':
                                return row.perPort?.rxDropped ?? null;
                            case 'txerror':
                                return row.perPort?.txError ?? null;
                            case 'rxerror':
                                return row.perPort?.rxError ?? null;
                            case 'txrate':
                                return row.perPort?.txRate ?? null;
                            case 'rxrate':
                                return row.perPort?.rxRate ?? null;
                            default:
                                return null;
                        }
                    };

                    let dataValue1 = getValue(a, orderBy || '');
                    let dataValue2 = getValue(b, orderBy || '');

                    // Special handling for Trunk VLAN
                    if (orderBy === 'Trunk VLAN') {
                        dataValue1 = Array.isArray(dataValue1) && dataValue1.length > 0 ? dataValue1[0] : null;
                        dataValue2 = Array.isArray(dataValue2) && dataValue2.length > 0 ? dataValue2[0] : null;
                    }

                    // Handle null/undefined values
                    let aValue = (dataValue1 == undefined || dataValue1 == null) ? (order === 'ASC' ? Infinity : -Infinity) : dataValue1;
                    let bValue = (dataValue2 == undefined || dataValue2 == null) ? (order === 'ASC' ? Infinity : -Infinity) : dataValue2;

                    if (order === 'ASC') {
                        return aValue > bValue ? 1 : aValue < bValue ? -1 : 0;
                    } else {
                        return aValue < bValue ? 1 : aValue > bValue ? -1 : 0;
                    }
                });
            }

            /** -----------------------------------------------------------
             * 8. COUNTS
             * ------------------------------------------------------------*/
            const counts = {
                All: allPortRows.length,
                Connected: allPortRows.filter(
                    it => it.perPort.status?.toLowerCase() === 'connected',
                ).length,
                POE: allPortRows.filter(it => (it.perPort.poe ?? 0) > 0).length,
                Errors: allPortRows.filter(
                    it =>
                        (it.perPort.errors?.some((e: any) => e.tx_error > 0 || e.rx_error > 0) ??
                            false) ||
                        (it.perPort.txError ?? 0) > 0 ||
                        (it.perPort.rxError ?? 0) > 0 ||
                        (it.perPort.txDropped ?? 0) > 0 ||
                        (it.perPort.rxDropped ?? 0) > 0,
                ).length,
            };

            /** -----------------------------------------------------------
             * 9. RETURN FINAL RESPONSE
             * ------------------------------------------------------------*/
            return {
                statistics: filteredRows,
                count: getCount ? counts : undefined,
            };
        } catch (error) {
            this.error('getVenueSwitchStatistics Error:', error);
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ['discrepancies'] },
    })
    @post("infrastructure/statistics", {
        responses: {
            '200': {
                description: "Get Infra Association Information",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfraAssociation",
                            description: "Infra Association Information",
                            type: "object",
                            additionalProperties: {
                                type: "object",
                                description: "Statistics for the infrastructure ID",
                                additionalProperties: true
                            }
                        }
                    }
                }
            },
        },
        summary: "Batch retrieve statistics for multiple infrastructure devices",
        description: `Retrieves port statistics for multiple infrastructure devices in a single request, supporting both switches and access points.

**Purpose:**
- Batch fetches port statistics for multiple infrastructure items to support association and discrepancy detection workflows
- Reduces network overhead by consolidating multiple statistics requests

**Key Validations:**
- Request body must contain valid \`infraIds\` array
- Each infrastructure ID must be accessible and active

**Required Fields:**
- \`infraIds\` - Array of infrastructure item IDs to fetch statistics for

**Request Body:**
- \`infraIds\` (required) - Array of infrastructure item IDs (numbers)
- \`infraCategory\` (optional) - Infrastructure category: \`switch\` or \`ap\` (default: \`switch\`)

**Response:**
- Returns object with infrastructure IDs as keys and their respective statistics as values
- Failed requests return \`null\` for that infrastructure ID

**Behavior:**
- Processes all infrastructure IDs in parallel using \`Promise.allSettled\`
- For switches: fetches \`Status\`, \`PoE\`, \`LoopDetection\`, \`Native VLAN\`, \`Trunk VLAN\` columns
- For APs: fetches \`Status\` column only
- Continues processing remaining IDs even if individual requests fail
- Logs errors for failed infrastructure IDs but includes them in response

**Error Responses:**
- \`400\` - Invalid request body or missing \`infraIds\`
- \`500\` - Internal server error during batch processing`,
    })
    async getStatisticsForAssociation(
        @requestBody({
            description: "Infra statistics request body",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["infraIds"],
                        properties: {
                            infraIds: {
                                type: "array",
                                description: "Array of Infrastructure IDs",
                                items: { type: "number" }
                            },
                            infraCategory: {
                                type: "string",
                                description: "Infrastructure Category",
                                default: "switch"
                            }
                        }
                    }
                }
            }
        })
        requestBody: { infraIds: number[]; infraCategory?: string }
    ): Promise<Object | undefined> {
        try {

            let { infraIds, infraCategory } = requestBody;

            this.info(`Fetching Infra Statistics Information for infraCategory ${infraCategory} and infraIds: ${infraIds}`);

            infraCategory = infraCategory?.toLowerCase() || 'switch';

            this.info(`Processing ${infraIds.length} infrastructure IDs: ${infraIds}`);

            const apiPromises = infraIds.map(async (infraId) => {
                try {

                    const response = infraCategory === 'switch' ? 
                    await this.statisticsService.getSwitchStatisticsData({id: infraId, columns: 'Status,PoE,LoopDetection,Native VLAN,Trunk VLAN', filter: 'All'})
                    : 
                    await this.statisticsService.getAPStatisticsData({id: infraId, columns: 'Status', filter: 'All'});

                    this.debug(`Successfully fetched data for infraId ${infraId}`);
                    return { infraId, data: response };

                } catch (error) {
                    this.error(`Exception while fetching data for infraId ${infraId}: Error`, error);
                    return {
                        infraId,
                        data: null,
                        error: Util.extractErrorMessage(error)
                    };
                }
            });

            const results = await Promise.allSettled(apiPromises);

            console.log(`API call results: ${JSON.stringify(results.length)}`);

            const apiResponse = {} as any;

            results.forEach((result, index) => {
                const infraId = infraIds[index];

                if (result.status === 'fulfilled') {
                    const { data, error } = result.value;
                    if (data && !error) {
                        apiResponse[infraId] = data;
                    } else {
                        this.warn(`Failed to get data for infraId ${infraId}: ${error}`);
                    }
                } else {
                    this.error(`Promise rejected for infraId ${infraId}: ${result.reason}`);
                }
            });

            return apiResponse;

        } catch (e) {
            this.error(`Error in getStatisticsForAssociation: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
}

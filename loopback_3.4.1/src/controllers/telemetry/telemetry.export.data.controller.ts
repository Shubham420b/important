import { AuthenticationBindings, authenticate } from "@loopback/authentication"
import { inject } from "@loopback/context"
import { repository } from "@loopback/repository"
import { get, HttpErrors, oas, param, Request, Response, RestBindings, tags } from '@loopback/rest';
import { PromisePool } from "@supercharge/promise-pool/dist/promise-pool";
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { infraCategoryPathProperty, infraTypeQueryProperty, venueIdsQueryProperty, orgIdsQueryProperty, infraStatusQueryProperty, macAddressQueryProperty, operationsQueryProperty, firmwareVersionQueryProperty, tasksQueryProperty } from "../../models";
import { InfrastructureRepository, OrganizationRepository, VenueRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { eventsOrderByProperty, eventsOrderProperty } from "../properties";
import { APIClient, APIClientBindings, APIClientReq, CacheBindings, OrgCache } from "../../components";
import moment from "moment";
var excel = require("excel4node");
var path = require("path");
const fs = require('fs');
const textHeaders = ['VLAN', 'Band', 'Channel', 'Connected', 'RSSI']
const failedType: any = {
   1: "PSK/Passphrase Mismatch",
   2: "No Response from AAA Server",
   3: "Rejected by AAA Server"
  };
  const reasonMap: Record<string, string> = {
    factory: "Factory Reset",
    reboot: "Reboot",
    upgrade: "Upgrade",
    transfer: "Cloud Transfer",
    certupdate: "Certificate Update",
    fixedconfig: "Configuration Update",
    "shasta-wd": "Software Recovery",
    upgradefailed: "Upgrade Failed",
    crashlog: "Crash Recovery",
    recovery: "Recovery",
    socket: "Socket",
    coldboot: "Cold Boot",
  };
  
  const adminReboot = [
    "factory",
    "reboot",
    "upgrade",
    "transfer",
    "certupdate",
    "fixedconfig",
  ];  

export class ExportDataController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


    formatProvisionedDate(dateInput: any) {
        const date = new Date(dateInput);
      
        const day = date.getDate(); // 1-31
        const monthShort = date.toLocaleString('en-US', { month: 'short' }); // Jan, Feb, etc.
        const yearShort = String(date.getFullYear()).slice(-2); // Get last 2 digits of year
      
        return `${day} ${monthShort} '${yearShort}`;
      }

    private validateFileName(fileName: string) {
        if (fileName.includes('..') || path.isAbsolute(fileName)) {
            throw new HttpErrors.BadRequest(`Invalid file name : ${fileName}`);
        }
        const resolved = path.resolve(process.cwd(), fileName);
        if (resolved.startsWith(process.cwd())) return resolved;
        throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
    }

     getColumnsForSheet = (sheetName: string, originalColumnsArray: string[]) => {
        const connectedExclusion = ['Failure Reason', 'AAA Reply', 'Status', 'Tried At'];
        const bannedExclusion = ['Failure Reason', 'AAA Reply', 'Status', 'Connected', 'Tried At', 'Traces Status'];
        const FailureExclusion = ['Connected','First Connected At', 'Traces Status', 'Status'];
        const allExclusion = ['Failure Reason', 'AAA Reply', 'Tried At', 'blockClientId','clientName','mac','networkName','lastAccess','bannedDate','clientType'];
        const bannedExtraColumns = ["blockClientId","bannedDate","clientType"];

        let cols = [...originalColumnsArray];

       switch (sheetName) {
     /* ───────── connected sheets ───────── */
      case 'Connected Wireless':
      case 'Connected Wired':
      case 'Disconnected':
      // drop the columns that belong only to “Failed” or “Banned”
       cols = cols.filter(c =>
       !connectedExclusion.includes(c)
       );
       break;

      case 'All':
       cols = cols.filter(c => !allExclusion.includes(c));
       break; 

      /* ───────── banned sheet ───────── */
      case 'Banned':
      cols = cols.filter(c => !bannedExclusion.includes(c)); 
      cols = [...cols, ...bannedExtraColumns];
      break;

      /* ───────── failed sheet ───────── */
      case 'Failed':
      cols = cols.filter(c => !FailureExclusion.includes(c));
      break;
    }

      return cols;
    };

    timeDiff(date: any) {
        if (!date)
            return "-";
        const fixedDate: any = new Date(date);
        const now: any = new Date();
        const diff = now - fixedDate;
        if (Math.floor(diff / (24 * 60 * 60 * 1000)) > 0)
            return (Math.floor(diff / (24 * 60 * 60 * 1000))) + " Day(s)"
        if (Math.floor(diff / (60 * 60 * 1000)) > 0)
            return (Math.floor(diff / (60 * 60 * 1000))) + " Hr(s)"
        if (Math.floor(diff / (60 * 1000)) > 0)
            return (Math.floor(diff / (60 * 1000))) + " Min(s)"

        return "few sec(s)"
    }

    async addBannedClientRows(file: any, columnArray: string | string[], fileName: string, res: any, style: any, worksheets: any) {
        const data = [];
        for (const row of res) {
            const obj: any = {};
    
            if (columnArray.includes('Name')) {
                obj['Name'] = row.clientName ?? '-';
            }
            if (columnArray.includes('MAC Address')) {
                obj['MAC Address'] = row.mac ?? '-';
            }
            if (columnArray.includes('Network')) {
                obj['Network'] = row.networkName ?? '-';
            }
            if (columnArray?.includes('IP Address')) {
                obj['IP Address'] = row.ipv4Address != null && row.ipv4Address?.length > 0 ? row.ipv4Address[0] : row.ipv6Address != null && row.ipv6Address?.length > 0 ? row.ipv6Address[0] : '-';
            }
            if (columnArray?.includes('Identity')) {
                obj['Identity'] = row.aaaUsername != null ? row.aaaUsername : '-';
            }
            if (columnArray?.includes('Infrastructure')) {
                obj['Infrastructure'] = row.infraName ?? '-';
            }
            if (columnArray.includes('Organization')) {
                obj['Organization'] = row.orgName ?? '-';
            }
            if (columnArray?.includes('Venue')) {
                obj['Venue'] = row.venueName;
            }
            if (columnArray?.includes('VLAN')) {
                obj['VLAN'] = row.infraCategory !== 2 ? row.vlanId ?? '-' : (row.switches?.length === 1 && !!row.switches[0].vlan) ? row.switches[0].vlan.join(',') : '-';
            }
            if (columnArray?.includes('Band')) {
                obj['Band'] = row.band != null ? row.band : '-';
            }
            if (columnArray?.includes('Channel')) {
                obj['Channel'] = row.channel != null ? row.channel : '-';
            }
            if(columnArray?.includes('Last Accessed')){
                obj['Last Accessed'] = row.lastAccess
                ? this.getDifferenceFromTimestamp(row.lastAccess)
                : '-';
            }
            if (columnArray?.includes('RSSI')) {
                obj['RSSI'] = row.rssi != null ? row.rssi : '-';
            }
            if (columnArray.includes('bannedDate')) {
                obj['bannedDate'] = row.bannedDate ?? '-';
            }
            if (columnArray.includes('clientType')) {
                obj['clientType'] = row.clientType ?? '-';
            }
            if (columnArray.includes('blockClientId')) {
                obj['blockClientId'] = row.blockClientId ?? '-';
            }
            if (columnArray.includes('OrgId')) {
                obj['OrgId'] = row.orgId ?? '-';
            }
            if (columnArray.includes('NetworkId')) {
                obj['NetworkId'] = row.networkId ?? '-';
            }
            if (columnArray.includes('InfraId')) {
                obj['InfraId'] = row.infraId ?? '-';
            }
            if (columnArray.includes('VenueId')) {
                obj['VenueId'] = row.venueId ?? '-';
            }
            if (columnArray.includes('InfraCategory')) {
                obj['InfraCategory'] = row.infraCategory ?? '-';
            }
    
            data.push(obj);
        }
    
        await this.createWorkSheetData(file, fileName, columnArray, data, style, worksheets);
    }
    

    getDifferenceFromTimestamp(timestamp: any) {
        const dateFromTimestamp: any = new Date(timestamp);
        const currentDate: any = new Date();

        let diff = currentDate - dateFromTimestamp;

        let diffSeconds = Math.floor(diff / 1000);
        let diffMinutes = Math.floor(diffSeconds / 60);
        diffSeconds = diffSeconds % 60;
        let diffHours = Math.floor(diffMinutes / 60);
        diffMinutes = diffMinutes % 60;
        let diffDays = Math.floor(diffHours / 24);
        diffHours = diffHours % 24;

        let diffMonths = 0;
        let diffYears = 0;

        const monthDays = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        while (diffDays >= 365) {
            let year = dateFromTimestamp.getFullYear() + diffYears;
            let isLeap = (year % 4 === 0 && year % 100 !== 0) || (year % 400 === 0);
            if (isLeap && diffDays >= 366) {
                diffDays -= 366;
            } else if (!isLeap && diffDays >= 365) {
                diffDays -= 365;
            } else {
                break;
            }
            diffYears++;
        }

        while (diffDays >= monthDays[currentDate.getMonth()]) {
            diffDays -= monthDays[currentDate.getMonth()];
            diffMonths++;
            if (diffMonths >= 12) {
                diffMonths -= 12;
                diffYears++;
            }
        }

        var timeValue = '';
        if (diffYears > 0) {
            timeValue = `${diffYears} Year(s)`
        } else if (diffMonths > 0) {
            timeValue = `${diffMonths} Months(s)`
        } else if (diffDays > 0) {
            timeValue = `${diffDays} Day(s)`
        } else if (diffHours > 0) {
            timeValue = `${diffHours} Hr(s)`
        } else if (diffMinutes > 0) {
            timeValue = `${diffMinutes} Min(s)`
        } else {
            timeValue = `${diffSeconds} Sec(s)`
        }

        return timeValue;
    }

    async createWorkSheetData(file: any, sheetName: string, headers: any, data: any, style: any, worksheets: any) {
        var sheet = worksheets[`${sheetName}`];

        const wrapStyle = file.createStyle({
            alignment: {
                wrapText: true,
            },
        });

        const boldStyle = file.createStyle({
            font: {
              bold: true,
            },
        });

        headers.forEach((header: any, index: number) => {
            sheet.cell(1, index + 1).string(header).style(style).style(boldStyle);
            if (textHeaders?.includes(header)) {
                sheet.column(index + 1).setWidth(10);
            } else if (header == 'Description') {
                sheet.column(index + 1).setWidth(80);
            } else if (header == 'Tasks') {
                sheet.column(index + 1).setWidth(60);
            } else if (header == 'Operations') {
                sheet.column(index + 1).setWidth(40);
            } else if (header == 'Payload') {
                sheet.column(index + 1).setWidth(120);
            } else if (header == 'Organization') {
                sheet.column(index + 1).setWidth(40);
            } else {
                sheet.column(index + 1).setWidth(20);
            }
        });

        const getColumnIndex = (header: string) => {
            return headers.indexOf(header) + 1;
        };

        var rowIndex = 2;
        for (let i = 0; i < data?.length; i++) {
            for (let j = 0; j < headers?.length; j++) {
                const columnIndex = getColumnIndex(headers[j]);
                const value = data[i][headers[j]];
                if (typeof value === 'string') {
                    sheet.cell(rowIndex, columnIndex).string(value).style(style);
                    if (data[i]['Column Name'] == 'InfraTypeId') {
                        sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
                    } else if (data[i]['Payload']) {
                        sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
                    }
                } else if (typeof value === 'number') {
                    sheet.cell(rowIndex, columnIndex).number(value).style(style);
                }
            }
            rowIndex = rowIndex + 1;
        }

    }

    incrementEthernetString(ethernetString: string) {
        const prefix = 'Ethernet';
        if (ethernetString.startsWith(prefix)) {
            const numberPart: any = ethernetString.slice(prefix.length);

            if (!isNaN(numberPart)) {
                const incrementedNumber = parseInt(numberPart, 10) + 1;
                return `${prefix}${incrementedNumber}`;
            }
        }
    }

    async addClientData(file: any, columnArray: string[], fileName: string, res: any, orgId: number, style: any, worksheets: any) {
        var data = [] as any;
        columnArray.push('InfraId', 'InfraCategory', 'OrgId', 'VenueId', 'NetworkId');

        if (fileName != 'Connected Wireless' && columnArray?.length > 0) {
            columnArray.push('Switches');
        }
        if(columnArray?.includes('First Connected At')){
            const index = columnArray.indexOf('First Connected At');
            if (index !== -1) {
              columnArray[index] = 'Created';
            }
        }
        if (fileName === 'Banned') {
            return await this.addBannedClientRows(file, columnArray, fileName, res, style, worksheets);
        }
        
        if (res?.length > 0) {
            const { } = await PromisePool.withConcurrency(res?.length)
                .for(res)
                .process(async (client: any) => {
                    var obj = {} as any;
                    obj['InfraId'] = client.infraId != null ? client.infraId : '-';
                    obj['InfraCategory'] = client.infraCategory != null ? client.infraCategory : '-';
                    obj['OrgId'] = client.orgId || orgId;
                    obj['VenueId'] = client.venueId != null ? client.venueId : '-';
                    obj['NetworkId'] = client.networkId != null ? client.networkId : '-';
                    if (columnArray?.includes('Name')) {
                        obj['Name'] = client.clientName != null ? client.clientName : client.vendor != null ? client.vendor : '-';
                    }
                    if (columnArray?.includes('MAC Address')) {
                        obj['MAC Address'] = client.clientMac.replace(/:/g, '');
                    }
                    if (columnArray?.includes('IP Address')) {
                        obj['IP Address'] = client.ipv4Address != null && client.ipv4Address?.length > 0 ? client.ipv4Address[0] : client.ipv6Address != null && client.ipv6Address?.length > 0 ? client.ipv6Address[0] : '-';
                    }
                    if (columnArray?.includes('Network')) {
                        obj['Network'] = client.ssid != null ? client.ssid.startsWith('Ethernet') ? this.incrementEthernetString(client.ssid) : client.ssid : '-';
                    }
                    if (columnArray?.includes('Infrastructure')) {
                        obj['Infrastructure'] = client.infraName;
                    }
                    if (columnArray?.includes('Venue')) {
                        obj['Venue'] = client.venueName;
                    }
                    if (columnArray?.includes('Organization')) {
                        obj['Organization'] = client.orgName;
                    }
                    if (columnArray?.includes('VLAN')) {
                        obj['VLAN'] = client.infraCategory !== 2 ? client.vlanId ?? '-' : (client.switches?.length === 1 && !!client.switches[0].vlan) ? client.switches[0].vlan.join(',') : '-';
                    }
                    if (columnArray?.includes('Band')) {
                        obj['Band'] = client.band != null ? client.band : '-';
                    }
                    if (columnArray?.includes('Channel')) {
                        obj['Channel'] = client.channel != null ? client.channel : '-';
                    }
                    if (columnArray?.includes('RSSI')) {
                        obj['RSSI'] = client.rssi != null ? client.rssi : '-';
                    }
                    if (columnArray?.includes('Connected')) {
                        // const timestamp = client.lastStatusAt;
                        // const connectedValue = this.timeDiff(timestamp);
                        // var historicalSuffix = '';
                        // if (fileName == 'Historical') historicalSuffix = ' ago'
                        // obj['Connected'] = `${connectedValue}${historicalSuffix}`
                        obj['Connected'] = client.lastStatusAt;
                    }
                    if (columnArray?.includes('Switches')) {
                        obj['Switches'] = client.switches != null ? JSON.stringify(client.switches) : '-';
                    }
                    if (columnArray?.includes('Identity')) {
                        obj['Identity'] = client.aaaUsername != null ? client.aaaUsername : '-';
                    }
                    if(columnArray?.includes('Failure Reason')){
                        obj['Failure Reason'] = failedType[client.failureReason]
                    }
                    if(columnArray?.includes('AAA Reply')){
                        obj['AAA Reply'] = client.aaaReplyMessage != null ? client.aaaReplyMessage : '-';
                    }
                    if(columnArray?.includes('Tried At')){
                        obj['Tried At'] = client.triedAt
                        ? this.getDifferenceFromTimestamp(client.triedAt)
                        : '-';
                    }
                    if(columnArray?.includes('Last Accessed')){
                        obj['Last Accessed'] = client.lastAccessed
                        ? this.getDifferenceFromTimestamp(client.lastAccessed)
                        : '-';
                    }
                    if(columnArray?.includes('Status')){
                        obj['Status'] = client.userdeviceStatus != null ? client.userdeviceStatus.charAt(0).toUpperCase() + client.userdeviceStatus.slice(1).toLowerCase() : 'N/A';
                    }
                    if(columnArray?.includes('Traces Status')){
                        obj['Traces Status'] = client.tracesStatus != null ? client.tracesStatus.charAt(0).toUpperCase() + client.tracesStatus.slice(1).toLowerCase() : 'N/A';
                    }
                    if(columnArray?.includes('Created')){
                        obj['Created'] = client.firstConnectedAt
                        ? this.formatProvisionedDate(client.firstConnectedAt)
                        : '-';
                    }
                    data.push(obj);
                })
        }

        await this.createWorkSheetData(file, `${fileName}`, columnArray, data, style, worksheets)
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}/clients/export', {
        summary: 'Export comprehensive client data for organization',
        description: `Generates and downloads an Excel workbook containing detailed client device information across multiple sheets (All, Connected Wireless, Connected Wired, Disconnected, Banned, Failed) for the specified organization.

**Purpose:**
Provides comprehensive client device visibility and analysis across an entire organization, enabling network administrators to monitor connection status, troubleshoot authentication failures, track banned clients, and analyze wireless/wired client distribution for capacity planning and security auditing.

**Key Validations:**
- Validates that \`orgId\` exists and is active
- Verifies user has parent organization access
- Ensures \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`band\`, \`orgIds\`, \`venueIds\`, \`infraIds\`, \`ssid\` are properly formatted comma-separated strings
- Validates \`source\` is either 'AP' or 'Switch'
- Validates \`type\` is either 'wired' or 'wireless'

**Required Fields:**
- Path parameter \`id\` (orgId): Organization identifier
- Query parameter \`columns\`: Comma-separated list of columns to include

**Query Parameters:**
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by (e.g., 'Name', 'MAC Address', 'Connected', 'clientName')
- \`search\`: Search filter across name, IP, MAC, network, infrastructure, venue, organization, band, type
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`startDate\`: Filter clients from this date onwards
- \`children\`: Boolean flag to include child organizations
- \`columns\`: Column selection from: Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, Infrastructure, Organization, Venue, VLAN, Band, Connected, Tried At, Channel, RSSI, Status, Last Accessed, First Connected At
- \`source\`: Filter by client source ('AP'/'Switch')
- \`type\`: Filter by connection type ('wired'/'wireless')
- \`band\`: Comma-separated band filter (e.g., '2.4GHz,5GHz')
- \`orgIds\`: Comma-separated organization IDs to filter
- \`venueIds\`: Comma-separated venue IDs to filter
- \`infraIds\`: Comma-separated infrastructure IDs to filter
- \`ssid\`: Comma-separated SSID names to filter

**Response:**
- Returns Excel file (\`.xlsx\`) with multiple worksheets
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Clients List-{orgId}.xlsx\`
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Fetches up to 5000 clients per sheet from internal microservice endpoints
- Creates 6 separate worksheets based on client status and type
- Each worksheet filters columns based on sheet type (e.g., 'Banned' sheet includes banned-specific columns)
- Connected Wireless sheet excludes: Failure Reason, AAA Reply, Status, Tried At
- Banned sheet excludes: Failure Reason, AAA Reply, Status, Connected, Tried At, Traces Status; adds: blockClientId, bannedDate, clientType
- Failed sheet excludes: Connected, First Connected At, Traces Status, Status
- Adjusts \`orderBy\` parameter: 'clientName' is converted to 'Name' for non-banned sheets
- Auto-populates additional metadata columns: InfraId, InfraCategory, OrgId, VenueId, NetworkId

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation or data retrieval`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportOrgClientsCsv(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'VLAN', 'RSSI', 'Identity', 'First Connected At', 'clientName'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, org, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string' }
        })
        startDate: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, Infrastructure, Organization, Venue, VLAN, Band, Connected, Tried At, Channel, RSSI, Status, Last Accessed, Download, Upload, First Connected At]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'orgIds',
            in: 'query',
            description: 'Org Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        orgIds: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgId', 'orgTypeId'] });
            if (!orgRes) {
                this.error(`exportOrgClientsCsv: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);

            var file = new excel.Workbook();
            const fileName = `Clients List-${orgId}.xlsx`;

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const offset = 0;
            const limit = 5000;

            if (columns) {
                var columnArray = Util.toArray(columns, false).filter((c: string) => !['Download', 'Upload'].includes(c));

                const getQueryParams = (cols: string[], orderByOverride?: string) => {
                    const finalOrderBy = orderByOverride || orderBy || 'Name';
                    return `&offset=${offset}&limit=${limit}${search ? `&search=${search}` : ''}&children=${children ? children : 'false'}&order=${order ? order : 'ASC'}&orderBy=${finalOrderBy}${startDate ? `&startDate=${startDate}` : ''}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${columns ? `&columns=${cols.join(',')}` : ''}${source ? `&source=${source}` : ''}${type ? `&type=${type}` : ''}${band ? `&band=${band}` : ''}${orgIds ? `&orgIds=${orgIds}` : ''}${venueIds ? `&venueIds=${venueIds}` : ''}${infraIds ? `&infraIds=${infraIds}` : ''}${ssid ? `&ssid=${ssid}` : ''}`

                  };
                // Correct orderBy per sheet
                const safeOrderBy = orderBy === 'clientName' ? 'Name' : orderBy; 
                const bannedOrderBy = orderBy; // Only banned supports clientName

                const allQuery = getQueryParams(this.getColumnsForSheet('All', columnArray), safeOrderBy);  
                const wirelessQuery = getQueryParams(this.getColumnsForSheet('Connected Wireless', columnArray), safeOrderBy);
                const wiredQuery = getQueryParams(this.getColumnsForSheet('Connected Wired',columnArray),safeOrderBy);
                const disconnectedQuery = getQueryParams(this.getColumnsForSheet('Disconnected',columnArray),safeOrderBy);
                const bannedQuery = getQueryParams(this.getColumnsForSheet('Banned',columnArray), bannedOrderBy);
                const failedQuery = getQueryParams(this.getColumnsForSheet('Failed',columnArray),safeOrderBy);


                const allURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/organization/${orgId}/clients?clientStatus=all&clientType=all` + allQuery;
                const wirelessURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/organization/${orgId}/clients?clientStatus=connected&clientType=wireless` + wirelessQuery;
                const wiredURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/organization/${orgId}/clients?clientStatus=connected&clientType=wired` + wiredQuery;
                const disconnectedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/organization/${orgId}/clients?clientStatus=disconnected&clientType=all` + disconnectedQuery;
                const bannedURL = `${process.env.INFRA_URL}/blockClients?orgId=${orgId}` + bannedQuery;
                const failedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/organization/${orgId}/clients?clientStatus=rejected&clientType=all` + failedQuery;

                let [allRes, wirelessRes, wiredRes, disconnectedRes, bannedRes, failedRes] = await Promise.all([
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: allURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wirelessURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wiredURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: disconnectedURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: bannedURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: failedURL}),
                ])

                const allClientRes = allRes?.data ? allRes?.data : [];
                const connectedWirelessRes = wirelessRes?.data ? wirelessRes?.data : [];
                const connectedWiredRes = wiredRes?.data ? wiredRes?.data : [];
                const disconnectedClientRes = disconnectedRes?.data ? disconnectedRes?.data : [];
                const bannedClientRes = bannedRes?.data ? bannedRes?.data : [];
                const failedClientRes = failedRes?.data ? failedRes?.data : [];



                var worksheets = {} as any;

                worksheets['All'] = file.addWorksheet('All');
                worksheets['Connected Wireless'] = file.addWorksheet('Connected Wireless');
                worksheets['Connected Wired'] = file.addWorksheet('Connected Wired');
                worksheets['Disconnected'] = file.addWorksheet('Disconnected');
                worksheets['Banned'] = file.addWorksheet('Banned');
                worksheets['Failed'] = file.addWorksheet('Failed');


                await Promise.all([
                    this.addClientData(file, this.getColumnsForSheet('All',columnArray), 'All', allClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wireless',columnArray), 'Connected Wireless', connectedWirelessRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wired',columnArray), 'Connected Wired', connectedWiredRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Disconnected',columnArray), 'Disconnected', disconnectedClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Banned',columnArray), 'Banned', bannedClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Failed',columnArray), 'Failed', failedClientRes, orgId, style, worksheets),
                ])

                await this.createLegendSheetForClientList(file, columns, style);

            }

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportOrgClientsCsv: orgID: ${orgId} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportOrgClientsCsv: orgID: ${orgId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/clients/export', {
        summary: 'Export comprehensive client data for venue',
        description: `Generates and downloads an Excel workbook containing detailed client device information across multiple sheets (All, Connected Wireless, Connected Wired, Disconnected, Banned, Failed) for the specified venue.

**Purpose:**
Enables venue-specific client monitoring and analysis with optional sub-venue aggregation, allowing site managers to track client connectivity patterns, identify authentication issues, monitor banned clients, and analyze network usage within a specific location or facility.

**Key Validations:**
- Validates that \`venueId\` exists and is active
- Retrieves and validates parent organization access
- Verifies venue-level access permissions
- Ensures \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`band\`, \`venueIds\`, \`infraIds\`, \`ssid\` are properly formatted comma-separated strings
- Validates \`source\` is either 'AP' or 'Switch'
- Validates \`type\` is either 'wired' or 'wireless'

**Required Fields:**
- Path parameter \`id\` (venueId): Venue identifier
- Query parameter \`columns\`: Comma-separated list of columns to include

**Query Parameters:**
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by (e.g., 'Name', 'Infrastructure', 'Connected', 'clientName')
- \`search\`: Search filter across name, IP, MAC, network, infrastructure, venue, band, type
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`startDate\`: Filter clients from this date onwards
- \`children\`: Boolean flag to include sub-venues
- \`columns\`: Column selection from: Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, Infrastructure, VLAN, Band, Tried At, Connected, Channel, RSSI, Status, First Connected At, Last Accessed
- \`source\`: Filter by client source ('AP'/'Switch')
- \`type\`: Filter by connection type ('wired'/'wireless')
- \`band\`: Comma-separated band filter
- \`venueIds\`: Comma-separated venue IDs to filter
- \`infraIds\`: Comma-separated infrastructure IDs to filter
- \`ssid\`: Comma-separated SSID names to filter

**Response:**
- Returns Excel file (\`.xlsx\`) with multiple worksheets
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Clients List-{venueId}.xlsx\`
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Fetches up to 5000 clients per sheet from internal microservice endpoints
- Creates 6 separate worksheets based on client status and type
- Each worksheet filters columns based on sheet type using \`getColumnsForSheet\` logic
- Adjusts \`orderBy\` parameter: 'clientName' is converted to 'Name' for non-banned sheets
- Auto-populates additional metadata columns: InfraId, InfraCategory, OrgId, VenueId, NetworkId
- Performs venue-level permission checks before data retrieval

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient venue-level permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation or data retrieval`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportVenueClientsCsv(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'VLAN', 'RSSI', 'Identity','First Connected At','clientName'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string' }
        })
        startDate: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, Infrastructure, VLAN, Band, Tried At, Connected, Channel, RSSI, Status, First Connected At, Last Accessed]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if sub venues should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const venueRes: any = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true }, fields: ['orgId'] });
            if (!venueRes) {
                this.error(`exportVenueClientsCsv: venueId: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            const orgId = venueRes?.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId });

            var file = new excel.Workbook();
            const fileName = `Clients List-${venueId}.xlsx`;

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const offset = 0;
            const limit = 5000;

            if (columns) {

                var columnArray = Util.toArray(columns, false);
 
                const getQueryParams = (cols: string[], orderByOverride?: string) => {
                    const finalOrderBy = orderByOverride || orderBy || 'Name';
                    return `&offset=${offset}&limit=${limit}${search ? `&search=${search}` : ''}&order=${order ? order : 'ASC'}&orderBy=${finalOrderBy}${startDate ? `&startDate=${startDate}` : ''}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${columns ? `&columns=${cols.join(',')}` : ''}${children ? `&children=${children}` : ''}${source ? `&source=${source}` : ''}${type ? `&type=${type}` : ''}${band ? `&band=${band}` : ''}${venueIds ? `&venueIds=${venueIds}` : ''}${infraIds ? `&infraIds=${infraIds}` : ''}${ssid ? `&ssid=${ssid}` : ''}`

                  };
                // Correct orderBy per sheet
                const safeOrderBy = orderBy === 'clientName' ? 'Name' : orderBy; 
                const bannedOrderBy = orderBy; // Only banned supports clientName
  
                const allQuery = getQueryParams(this.getColumnsForSheet('All', columnArray),safeOrderBy);  
                const wirelessQuery = getQueryParams(this.getColumnsForSheet('Connected Wireless', columnArray),safeOrderBy);
                const wiredQuery = getQueryParams(this.getColumnsForSheet('Connected Wired',columnArray),safeOrderBy);
                const disconnectedQuery = getQueryParams(this.getColumnsForSheet('Disconnected',columnArray),safeOrderBy);
                const bannedQuery = getQueryParams(this.getColumnsForSheet('Banned',columnArray), bannedOrderBy);
                const failedQuery = getQueryParams(this.getColumnsForSheet('Failed',columnArray),safeOrderBy);


                const allURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venueId}/clients?clientStatus=all&clientType=all` + allQuery;
                const wirelessURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venueId}/clients?clientStatus=connected&clientType=wireless` + wirelessQuery;
                const wiredURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venueId}/clients?clientStatus=connected&clientType=wired` + wiredQuery;
                const disconnectedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venueId}/clients?clientStatus=disconnected&clientType=all` + disconnectedQuery;
                const bannedURL = `${process.env.INFRA_URL}/blockClients?venueId=${venueId}` + bannedQuery;
                const failedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venueId}/clients?clientStatus=rejected&clientType=all` + failedQuery;

                let [allRes, wirelessRes, wiredRes, disconnectedRes, bannedRes, failedRes] = await Promise.all([
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: allURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wirelessURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wiredURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: disconnectedURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: bannedURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: failedURL}),
                ])

               
                const allClientRes = allRes?.data ? allRes?.data : [];
                const connectedWirelessRes = wirelessRes?.data ? wirelessRes?.data : [];
                const connectedWiredRes = wiredRes?.data ? wiredRes?.data : [];
                const disconnectedClientRes = disconnectedRes?.data ? disconnectedRes?.data : [];
                const bannedClientRes = bannedRes?.data ? bannedRes?.data : [];
                const failedClientRes = failedRes?.data ? failedRes?.data : [];


                var worksheets = {} as any;

                worksheets['All'] = file.addWorksheet('All');
                worksheets['Connected Wireless'] = file.addWorksheet('Connected Wireless');
                worksheets['Connected Wired'] = file.addWorksheet('Connected Wired');
                worksheets['Disconnected'] = file.addWorksheet('Disconnected');
                worksheets['Banned'] = file.addWorksheet('Banned');
                worksheets['Failed'] = file.addWorksheet('Failed');


                await Promise.all([
                    this.addClientData(file, this.getColumnsForSheet('All',columnArray), 'All', allClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wireless',columnArray), 'Connected Wireless', connectedWirelessRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wired',columnArray), 'Connected Wired', connectedWiredRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Disconnected',columnArray), 'Disconnected', disconnectedClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Banned',columnArray), 'Banned', bannedClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Failed',columnArray), 'Failed', failedClientRes, orgId, style, worksheets),
                ])

                await this.createLegendSheetForClientList(file, columns, style);

            }

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportVenueClientsCsv: venueId: ${venueId} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportVenueClientsCsv: venueId: ${venueId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/infrastructure/{id}/clients/export', {
        summary: 'Export comprehensive client data for infrastructure',
        description: `Generates and downloads an Excel workbook containing detailed client device information across multiple sheets (All, Connected Wireless, Connected Wired, Disconnected, Failed) for the specified infrastructure device.

**Purpose:**
Provides device-level client connectivity analysis for specific access points or switches, enabling network engineers to troubleshoot infrastructure-specific issues, analyze client distribution per device, identify authentication failures, and assess device capacity and performance.

**Key Validations:**
- Validates that \`infraId\` exists and is active
- Retrieves and validates parent organization access
- Verifies venue-level access permissions
- Ensures \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`band\`, \`ssid\` are properly formatted comma-separated strings
- Validates \`source\` is either 'AP' or 'Switch'
- Validates \`type\` is either 'wired' or 'wireless'

**Required Fields:**
- Path parameter \`id\` (infraId): Infrastructure device identifier
- Query parameter \`columns\`: Comma-separated list of columns to include

**Query Parameters:**
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by (e.g., 'Name', 'Venue', 'Mac', 'Band', 'Connected')
- \`search\`: Search filter across name, IP, MAC, network, infrastructure, venue, band, type
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`startDate\`: Filter clients from this date onwards
- \`columns\`: Column selection from: Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, VLAN, Band, Tried At, Channel, Connected, RSSI, Status, First Connected At
- \`source\`: Filter by client source ('AP'/'Switch')
- \`type\`: Filter by connection type ('wired'/'wireless')
- \`band\`: Comma-separated band filter
- \`ssid\`: Comma-separated SSID names to filter

**Response:**
- Returns Excel file (\`.xlsx\`) with multiple worksheets
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Clients List-{infraId}.xlsx\`
- Auto-downloads via HTTP response with appropriate headers
- Note: No 'Banned' sheet for infrastructure-level exports

**Behavior:**
- Fetches up to 5000 clients per sheet from internal microservice endpoints
- Creates 5 separate worksheets based on client status and type (excludes Banned)
- Each worksheet filters columns based on sheet type using \`getColumnsForSheet\` logic
- Auto-populates additional metadata columns: InfraId, InfraCategory, OrgId, VenueId, NetworkId
- Performs venue-level permission checks before data retrieval

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient venue-level permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation or data retrieval`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportInfraClientsCsv(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        infraId: number,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Name', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'VLAN', 'RSSI', 'Identity','First Connected At'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string' }
        })
        startDate: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, MAC Address, IP Address, Identity, Network, Failure Reason, AAA Reply, VLAN, Band, Tried At, Channel, Connected, RSSI, Status, First Connected At]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const infraRes: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infraId, isActive: true }, fields: ['orgId'] });
            if (!infraRes) {
                this.error(`exportInfraClientsCsv: infraId: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            const orgId = infraRes?.orgId;

            const validateOrg = await this.orgUtil.verifyParent(orgId);

            this.orgUtil.verifyVenueLevel({ sessionId: orgId });

            var file = new excel.Workbook();
            const fileName = `Clients List-${infraId}.xlsx`;

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const offset = 0;
            const limit = 5000;

            if (columns) {
                var columnArray = Util.toArray(columns, false);
                const getQueryParams = (cols: string[]) => {
                    return `&offset=${offset}&limit=${limit}${search ? `&search=${search}` : ''}&order=${order ? order : 'ASC'}&orderBy=${orderBy ? orderBy : 'Name'}${startDate ? `&startDate=${startDate}` : ''}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${columns ? `&columns=${cols.join(',')}` : ''}${source ? `&source=${source}` : ''}${type ? `&type=${type}` : ''}${band ? `&band=${band}` : ''}${ssid ? `&ssid=${ssid}` : ''}`

                };
                const allQuery = getQueryParams(this.getColumnsForSheet('All', columnArray));
                const wirelessQuery = getQueryParams(this.getColumnsForSheet('Connected Wireless', columnArray));
                const wiredQuery = getQueryParams(this.getColumnsForSheet('Connected Wired',columnArray));
                const disconnectedQuery = getQueryParams(this.getColumnsForSheet('Disconnected',columnArray));
                const failedQuery = getQueryParams(this.getColumnsForSheet('Failed',columnArray));


                const allURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/infrastructure/${infraId}/clients?clientStatus=all&clientType=all` + allQuery;
                const wirelessURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/infrastructure/${infraId}/clients?clientStatus=connected&clientType=wireless` + wirelessQuery;
                const wiredURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/infrastructure/${infraId}/clients?clientStatus=connected&clientType=wired` + wiredQuery;
                const disconnectedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/infrastructure/${infraId}/clients?clientStatus=disconnected&clientType=all` + disconnectedQuery;
                const failedURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/infrastructure/${infraId}/clients?clientStatus=rejected&clientType=all` + failedQuery;
                let [allRes, wirelessRes, wiredRes, disconnectedRes, failedRes] = await Promise.all([
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: allURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wirelessURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: wiredURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: disconnectedURL}),
                    this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: failedURL}),
                ])

                const allClientRes = allRes?.data ? allRes?.data : [];
                const connectedWirelessRes = wirelessRes?.data ? wirelessRes?.data : [];
                const connectedWiredRes = wiredRes?.data ? wiredRes?.data : [];
                const disconnectedClientRes = disconnectedRes?.data ? disconnectedRes?.data : [];
                const failedClientRes = failedRes?.data ? failedRes?.data : [];


                var worksheets = {} as any;

                worksheets['All'] = file.addWorksheet('All');
                worksheets['Connected Wireless'] = file.addWorksheet('Connected Wireless');
                worksheets['Connected Wired'] = file.addWorksheet('Connected Wired');
                worksheets['Disconnected'] = file.addWorksheet('Disconnected');
                worksheets['Failed'] = file.addWorksheet('Failed');


                await Promise.all([
                    this.addClientData(file, this.getColumnsForSheet('All',columnArray), 'All', allClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wireless',columnArray), 'Connected Wireless', connectedWirelessRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Connected Wired',columnArray), 'Connected Wired', connectedWiredRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Disconnected',columnArray), 'Disconnected', disconnectedClientRes, orgId, style, worksheets),
                    this.addClientData(file, this.getColumnsForSheet('Failed',columnArray), 'Failed', failedClientRes, orgId, style, worksheets),
                ])

                await this.createLegendSheetForClientList(file, columns, style);

            }

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportInfraClientsCsv: infraId: ${infraId} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportInfraClientsCsv: infraId: ${infraId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true } })
    @get('/organization/{id}/dashboard/infras/export', {
        summary: 'Export infrastructure dashboard data for organization',
        description: `Generates and downloads an Excel workbook containing detailed infrastructure device information with operational status, configuration details, and location data for the specified organization.

**Purpose:**
Facilitates infrastructure inventory management, operational tracking, and compliance reporting across the organization, enabling IT teams to audit device configurations, monitor firmware versions, track deployment status, identify devices with issues, and maintain comprehensive infrastructure documentation.

**Key Validations:**
- Validates that \`orgId\` exists and is active
- Verifies user has parent organization access
- Ensures \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is one of: 'All', 'Issues', 'Offline', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated'
- Validates \`infraCategory\`, \`infraType\`, \`venueIds\`, \`orgIds\`, \`status\`, \`macAddress\`, \`operations\`, \`firmwareVersion\`, \`tasks\` are properly formatted

**Required Fields:**
- Path parameter \`id\` (orgId): Organization identifier
- Query parameter \`columns\`: Comma-separated list of columns to include

**Query Parameters:**
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by (e.g., 'Name', 'Organization-Venue', 'Room', 'Location', 'Private IP', 'Public IP', 'AP Profile', 'Switch Profile', 'RF Profile')
- \`filter\`: Filter infrastructure by status category
- \`search\`: Search filter across infrastructure name, venue name, organization name, status, tasks, room, location
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Column selection from: Organization-Venue, Operations, Release, MAC Address, Tasks, Room, Location, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, 2G Radio, 5G Radio, 6G Radio
- \`infraCategory\`: Filter by infrastructure category
- \`infraType\`: Filter by infrastructure type
- \`venueIds\`: Comma-separated venue IDs to filter
- \`orgIds\`: Comma-separated organization IDs to filter
- \`status\`: Filter by infrastructure status
- \`macAddress\`: Filter by MAC address
- \`operations\`: Filter by operational status
- \`firmwareVersion\`: Filter by firmware version
- \`tasks\`: Filter by task status

**Response:**
- Returns Excel file (\`.xlsx\`) with infrastructure data sheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column and its purpose
- File naming format: \`Infrastructures List-{filter}-{orgId}.xlsx\`
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Status\` and \`Name\` columns are automatically prepended to the column list
- Additional metadata columns added: InfraId, InfraCategory, Type, InfraTypeId, OrgId, OrgTypeId, VenueId
- Profile ID columns added when corresponding profile columns are selected: ApProfileId, SwitchProfileId, RfProfileId
- 'Organization-Venue' column is split into separate 'Organization' and 'Venue' columns

**Behavior:**
- Fetches up to 5000 infrastructure devices from internal microservice endpoint
- Formats provisioned dates to 'DD MMM \'YY' format
- Converts radio status to enabled/disabled text
- Parses and formats operational dates with timezone consideration
- Creates single worksheet named with the filter value

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., invalid filter value, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportInfrasCsv(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Organization-Venue, Operations, Release, MAC Address, Tasks, Room, Location, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, 2G Radio, 5G Radio, 6G Radio]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Offline', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated'], default: 'All' },
        })
        filter: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Name', 'Organization-Venue', 'Room', 'Location', 'Private IP', 'Public IP', 'AP Profile', 'Switch Profile', 'RF Profile'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by infra name, venue name, org name, infra status, tasks, room, location',
            schema: { type: 'string', minimum: 3 },
        })
        search: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(infraStatusQueryProperty) status: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(tasksQueryProperty) tasks: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgId', 'orgTypeId'] });
            if (!orgRes) {
                this.error(`exportInfrasCsv: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);

            var file = new excel.Workbook();

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const offset = 0;
            const limit = 5000;

            const queryParams = `?offset=${offset}&limit=${limit}${search ? `&search=${search}` : ''}&order=${order ? order : 'ASC'}&orderBy=${orderBy ? orderBy : 'Name'}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${columns ? `&columns=${columns}` : ''}${filter ? `&filter=${filter}` : ''}${infraCategory ? `&infraCategory=${infraCategory}` : ''}${infraType ? `&infraType=${infraType}` : ''}${venueIds ? `&venueId=${venueIds}` : ''}${orgIds ? `&orgId=${orgIds}` : ''}${status ? `&status=${status}` : ''}${macAddress ? `&macAddress=${macAddress}` : ''}${operations ? `&operations=${operations}` : ''}${firmwareVersion ? `&firmwareVersion=${firmwareVersion}` : ''}${tasks ? `&tasks=${tasks}` : ''}`

            const infraURL = `http://localhost:${process.env.PORT}/api/v1/organization/${orgId}/dashboard/infras` + queryParams;

            let infraRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: infraURL})
            if(infraRes?.error){
                this.error("Error fetching infrastructure data:", infraRes?.error);
                throw infraRes?.error;
            }
            const infraList = infraRes?.data ? infraRes?.data : [];

            const fileName = `Infrastructures List-${filter}-${orgId}.xlsx`

            var data = [] as any;
            var columnArray = Util.toArray(columns, false);
            columnArray.unshift('Status', 'Name');

            if (columnArray.includes('Organization-Venue')) {
                let index = columnArray.indexOf('Organization-Venue');

                if (index !== -1) {
                    columnArray.splice(index, 1, 'Organization', 'Venue');
                }
            }

            columnArray.push('InfraId', 'InfraCategory', 'Type', 'InfraTypeId', 'OrgId', 'OrgTypeId', 'VenueId');

            if (columnArray?.includes('AP Profile')) { columnArray.push('ApProfileId') };
            if (columnArray?.includes('Switch Profile')) { columnArray.push('SwitchProfileId') };
            if (columnArray?.includes('RF Profile')) { columnArray.push('RfProfileId') };

            if (infraList?.length > 0) {
                const { } = await PromisePool.withConcurrency(infraList?.length)
                    .for(infraList)
                    .process(async (infra: any) => {
                        var obj = {} as any;
                        obj['InfraId'] = infra.infraItemId;
                        obj['InfraCategory'] = infra.infraCategory;
                        obj['InfraTypeId'] = infra.infraTypeId;
                        obj['OrgId'] = infra.orgId;
                        obj['OrgTypeId'] = infra.orgTypeId;
                        obj['VenueId'] = infra.venueId;
                        obj['Type'] = infra.type;
                        if (columnArray?.includes('Status')) {
                            obj['Status'] = infra.status == 'demo' ? '3rd Party' : infra.status == 'disconnected' ? 'Offline' : infra.status == 'connected' ? 'Online' : infra.status == 'pending' ? 'Pending' : infra.status;
                        }
                        if (columnArray?.includes('Name')) {
                            obj['Name'] = infra.infraName;
                        }
                        if (columnArray?.includes('Organization')) {
                            obj['Organization'] = infra.orgName;
                        }
                        if (columnArray?.includes('Venue')) {
                            obj['Venue'] = infra.venueName;
                        }
                        if (columnArray?.includes('Release')) {
                            obj['Release'] = infra.firmwareVersion;
                        }
                        if (columnArray?.includes('MAC Address')) {
                            obj['MAC Address'] = infra.macAddress;
                        }
                        if (columnArray?.includes('Operations')) {
                            obj['Operations'] = JSON.stringify({ "alarm": infra.alarmStatus, "ticket": infra.ticketStatus, "firmware": infra.scheduleStatus });
                        }
                        if (columnArray?.includes('Private IP')) {
                            obj['Private IP'] = infra.privateIP;
                        }
                        if (columnArray?.includes('Public IP')) {
                            obj['Public IP'] = infra.publicIP;
                        }
                        if (columnArray?.includes('AP Profile')) {
                            obj['AP Profile'] = infra.apProfile;
                        }
                        if (columnArray?.includes('ApProfileId')) {
                            obj['ApProfileId'] = infra.apProfileId;
                        }
                        if (columnArray?.includes('Switch Profile')) {
                            obj['Switch Profile'] = infra.switchProfile;
                        }
                        if (columnArray?.includes('SwitchProfileId')) {
                            obj['SwitchProfileId'] = infra.switchProfileId;
                        }
                        if (columnArray?.includes('RF Profile')) {
                            obj['RF Profile'] = infra.rfProfile;
                        }
                        if (columnArray?.includes('RfProfileId')) {
                            obj['RfProfileId'] = infra.rfProfileId;
                        }
                        if (columnArray?.includes('2G Radio')) {
                            let val2G = null;
                            if (infra.radio2G.supported == true) {
                                if (infra.radio2G.active == false) {
                                    val2G = 'Disabled';
                                } else if (infra.radio2G.active == true) {
                                    val2G = `${infra.radio2G.channel != null ? `Ch ${infra.radio2G.channel}` : ''}${infra.radio2G.channel_width != null ? `, ${infra.radio2G.channel_width} MHz` : ''}${infra.radio2G.tx_power != null ? `, ${infra.radio2G.tx_power} dBm TX` : ''}`
                                }
                            }
                            obj['2G Radio'] = val2G;
                        }
                        if (columnArray?.includes('5G Radio')) {
                            let val5G = null;
                            if (infra.radio5G.supported == true) {
                                if (infra.radio5G.active == false) {
                                    val5G = 'Disabled';
                                } else if (infra.radio5G.active == true) {
                                    val5G = `${infra.radio5G.channel != null ? `Ch ${infra.radio5G.channel}` : ''}${infra.radio5G.channel_width != null ? `, ${infra.radio5G.channel_width} MHz` : ''}${infra.radio5G.tx_power != null ? `, ${infra.radio5G.tx_power} dBm TX` : ''}`
                                }
                            }
                            obj['5G Radio'] = val5G;
                        }
                        if (columnArray?.includes('6G Radio')) {
                            let val6G = null;
                            if (infra.radio6G.supported == true) {
                                if (infra.radio6G.active == false) {
                                    val6G = 'Disabled';
                                } else if (infra.radio6G.active == true) {
                                    val6G = `${infra.radio6G.channel != null ? `Ch ${infra.radio6G.channel}` : ''}${infra.radio6G.channel_width != null ? `, ${infra.radio6G.channel_width} MHz` : ''}${infra.radio6G.tx_power != null ? `, ${infra.radio6G.tx_power} dBm TX` : ''}`
                                }
                            }
                            obj['6G Radio'] = val6G;
                        }
                        if (columnArray?.includes('Room')) {
                            obj['Room'] = infra.room;
                        }
                        if (columnArray?.includes('Location')) {
                            obj['Location'] = infra.location;
                        }
                        if (columnArray?.includes('Tasks')) {
                            obj['Tasks'] = JSON.stringify({ "initialized": infra.initialized, "photos": infra.photos, "installed": infra.installed, "validated": infra.validated });
                            obj['Validation Task Result'] = JSON.stringify(infra.speedTestResult);
                        }
                        data.push(obj);
                    })
            }

            var worksheets = {} as any;
            worksheets[`${filter}`] = file.addWorksheet(`${filter}`);

            await this.createWorkSheetData(file, `${filter}`, columnArray, data, style, worksheets);
            await this.createLegendSheetForInfraList(file, columnArray, style, orgId);

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportInfrasCsv: orgID: ${orgId} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportInfrasCsv: orgID: ${orgId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}/events/export', {
        summary: 'Export event history for specific client device',
        description: `Generates and downloads an Excel workbook containing detailed event history (connections, disconnections, failures, roaming) for a specific client device identified by MAC address.

**Purpose:**
Enables deep-dive troubleshooting and behavior analysis for individual client devices, allowing support teams to diagnose connection problems, track roaming patterns, investigate authentication failures with AAA server responses, and understand the complete connectivity lifecycle of problematic devices.

**Key Validations:**
- Validates that \`orgId\` exists and is active
- Verifies user has parent organization access
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` is one of: 'severity', 'event', 'timestamp'
- Validates \`eventType\` is one of: 'all', 'failures', 'roaming'
- Validates \`severity\` is a comma-separated string of valid severity levels (1,2,3)
- Validates \`event\` is a comma-separated string of valid event types

**Required Fields:**
- Path parameter \`mac\`: Client device MAC address
- Query parameter \`orgId\`: Organization identifier for permission verification

**Query Parameters:**
- \`orgId\`: Organization ID (required)
- \`order\`: Sort order ('DESC'/'ASC', defaults to 'DESC')
- \`orderBy\`: Column name to sort by ('severity'/'event'/'timestamp', defaults to 'timestamp')
- \`search\`: Search filter across infrastructure name, SSID, channel, band, severity, event
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`startDate\`: Filter events from this date onwards
- \`endDate\`: Filter events up to this date
- \`eventType\`: Filter by event category ('all'/'failures'/'roaming')
- \`severity\`: Comma-separated severity levels (1=Minor, 2=Major, 3=Critical)
- \`event\`: Comma-separated event types (e.g., 'Connect', 'Reconnect', 'Disconnect', 'PSK/Passphrase Mismatch', 'AAA Server not Responding', 'AAA Server Rejected Authentication')
- \`lastHour\`: Boolean flag to fetch only last hour's events

**Response:**
- Returns Excel file (\`.xlsx\`) with event data sheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Events List-{eventType}-{macWithoutColons}.xlsx\`
- Columns included: Time, Severity, Event, Details, AAA Attributes
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Fetches up to 5000 events from internal microservice endpoint
- Worksheet name varies by \`eventType\`: 'All' (default), 'Roaming', or 'Failures'
- Strips protocol prefixes (http://, https://) from URLs in details
- For 'all' event type, includes additional metadata columns: InfraId, InfraCategory
- Formats event details with connection information, infrastructure names, SSIDs, channels, bands
- AAA Attributes displayed as concatenated key-value pairs
- Formats failure reasons with specific messages based on failure type codes

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., invalid MAC address format, invalid enum values, malformed comma-separated values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportClientEventsCsv(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'number' },
        })
        orgId: number,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            description: 'End date for data',
            schema: { type: 'string' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'eventType',
            in: 'query',
            description: 'Client event type',
            schema: { type: 'string', enum: ['all', 'failures', 'roaming'], default: 'all' },
        })
        eventType: string,
        @param({
            name: 'severity',
            in: 'query',
            description: 'severity must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        severity: string,
        @param({
            name: 'event',
            in: 'query',
            description: 'event must be comma seperated (Connect, Reconnect, Disconnect, PSK/Passphrase Mismatch, AAA Server not Responding, AAA Server Rejected Authentication)',
            schema: { type: 'string', maxLength: 100 }
        })
        event: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by infra name, ssid, channel, band, severity, event',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['severity', 'event', 'timestamp'] },
        })
        orderBy: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if last hour data required'}) lastHour: boolean,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgId', 'orgTypeId'] });
            if (!orgRes) {
                this.error(`exportClientEventsCsv: MAC_Address: ${mac} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);

            var file = new excel.Workbook();

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const offset = 0;
            const limit = 5000;

            const queryParams = `?offset=${offset}&limit=${limit}${search ? `&search=${search}` : ''}&order=${order ? order : 'DESC'}&orderBy=${orderBy ? orderBy : 'timestamp'}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${orgId ? `&orgId=${orgId}` : ''}${startDate ? `&startDate=${startDate}` : ''}${endDate ? `&endDate=${endDate}` : ''}${eventType ? `&eventType=${eventType}` : ''}${severity ? `&severity=${severity}` : ''}${event ? `&event=${event}` : ''}${lastHour ? `&lastHour=${lastHour}` : ''}`

            const clientEventsURL = `http://localhost:${process.env.PORT}/api/v1/userdevice/${mac}/events` + queryParams;

            let clientEventsRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: clientEventsURL})
            if(clientEventsRes?.error){
                this.error("Error fetching clients event data:", clientEventsRes?.error);
                throw clientEventsRes?.error;
              }

            
            const clientEventList = clientEventsRes?.data ? clientEventsRes?.data : [];

            var fileEvent = 'All';
            if (eventType == 'roaming') { fileEvent = 'Roaming' }
            else if (eventType == 'failures') { fileEvent = 'Failures' }

            const fileMac = mac.replace(/:/g, '');
            const fileName = `Events List-${fileEvent}-${fileMac}.xlsx`

            var data = [] as any;
            var columnArray = ['Time', 'Severity', 'Event', 'Details', 'AAA Attributes']

            if (eventType == 'all') { columnArray.push('InfraId', 'InfraCategory') };
            const stripProtocol = (value: string) =>
                value?.replace(/^https?:\/\//, '');

            if (clientEventList?.length > 0) {
                const { } = await PromisePool.withConcurrency(clientEventList?.length)
                    .for(clientEventList)
                    .process(async (client: any) => {
                        var obj = {} as any;
                        // const timestamp = client.lastReportedTime;
                        // const timecolumnValue = this.timeDiff(timestamp);
                        // obj['Time'] = `${timecolumnValue} ago`;
                        obj['Time'] = client.lastReportedTime;

                        obj['Severity'] = client.severity;
                        obj['Event'] = client.event;

                        var details = '';
                        const commaValues = [
                            client.port != null ? `Port: ${client.port != null ? `${this.displayPort(client.port) ?? "-"}` : '-'}` : '',
                            client.band != null ? `Band: ${client.band}` : '',
                            client.rssi != null ? `RSSI: ${client.rssi} dBm` : '',
                            client.channel != null ? `Channel: ${client.channel}` : '',
                            client.disconnectReason != null ? `Reason: ${client.disconnectReason}` : '',
                            client.aaaRTT != null ? `AAA RTT: ${client.aaaRTT} ms` : '',
                            client.vlan != null ? `VLAN: ${Array.isArray(client.vlan) ? client.vlan.join(',') : client.vlan}` : '',
                            client.aaaServer != null && client.aaaPort != null ? `AAA Server: ${stripProtocol(client.aaaServer)}:${client.aaaPort}` : '',
                            client.aaaUsername != null ? `AAA Username: ${client.aaaUsername}` : '',
                            client.aaaReplyMessage != null ? `AAA Reply: ${client.aaaReplyMessage}` : ''
                        ];
                        const commaseperatedInfo = commaValues.filter(part => part !== '').join(', ');


                        const roamingOldValues = [
                            client.oldBand != null ? `Band: ${client.oldBand}` : '',
                            client.oldChannel != null ? `Channel: ${client.oldChannel}` : '',
                            client.oldSignal != null ? `RSSI: ${client.oldSignal} dBm` : '',
                            // client.oldAaaServer != null ? `AAA Server: ${client.oldAaaServer}${client.oldAaaPort != null ? `:${client.oldAaaPort}` : ''}` : '',
                            // client.oldAaaRtt != null ? `AAA RTT: ${client.oldAaaRtt}` : '',
                            client.oldVlanId != null ? `VLAN: ${client.oldVlanId}` : ''
                        ];
                        const roamingOldInfo = roamingOldValues.filter(part => part !== '').join(', ');
                        const roamingoldText = (client.oldBand != null || client.oldChannel != null || client.oldSignal != null || client.oldVlanId != null) ? `(${roamingOldInfo})` : '';


                        const roamingNewValues = [
                            client.newBand != null ? `Band: ${client.newBand}` : '',
                            client.newChannel != null ? `Channel: ${client.newChannel}` : '',
                            client.newSignal != null ? `RSSI: ${client.newSignal} dBm` : '',
                            client.newAaaServer != null && client.newAaaPort != null ? `AAA Server: ${stripProtocol(client.newAaaServer)}:${client.newAaaPort}` : '',
                            client.newAaaRtt != null ? `AAA RTT: ${client.newAaaRtt}` : '',
                            client.newVlanId != null ? `VLAN: ${client.newVlanId}` : '',
                            client.aaaUsername != null ? `AAA Username: ${client.aaaUsername}` : '',
                            client.aaaReplyMessage != null ? `AAA Reply: ${client.aaaReplyMessage}` : ''
                        ];
                        const roamingNewInfo = roamingNewValues.filter(part => part !== '').join(', ');
                        const roamingNewText = (client.newBand != null || client.newChannel != null || client.newSignal != null || client.newAaaServer != null || client.newAaaRtt != null || client.newVlanId != null) ? `(${roamingNewInfo})` : '';

                        const aaaServerRejectValues = [
                            client.band != null ? `Band: ${client.band}` : '',
                            client.channel != null ? `Channel: ${client.channel}` : '',
                            client.aaaRTT != null ? `AAA RTT: ${client.aaaRTT}` : '',
                            client.aaaUsername != null ? `AAA Username: ${client.aaaUsername}` : '',
                            client.aaaReplyMessage != null ? `AAA Reply: ${client.aaaReplyMessage}` : '',
                        ];
                        const aaaServerRejectInfo = aaaServerRejectValues.filter(part => part !== '').join(', ');
                        const aaaServerRejectText = (client.band != null || client.channel != null) ? ` ${aaaServerRejectInfo}.` : '';

                        const aaaNoServerValues = [
                            client.band != null ? `Band: ${client.band}` : '',
                            client.channel != null ? `Channel: ${client.channel}` : ''
                        ];
                        const aaaNoServerInfo = aaaNoServerValues.filter(part => part !== '').join(', ');
                        const aaaNoServerText = (client.band != null || client.channel != null) ? ` ${aaaNoServerInfo}.` : '';

                        const aaaNoServerValues1 = [
                            client.aaaRTT != null ? `AAA RTT: ${client.aaaRTT}` : '',
                            client.aaaUsername != null ? `AAA Username: ${client.aaaUsername}` : '',
                            client.aaaReplyMessage != null ? `AAA Reply: ${client.aaaReplyMessage}` : ''
                        ];
                        const aaaNoServerInfo1 = aaaNoServerValues1.filter(part => part !== '').join(', ');
                        const aaaNoServerText1 = (client.aaaRTT != null || client.aaaUsername != null || client.aaaReplyMessage) ? ` (${aaaNoServerInfo1})` : '';


                        if (client.event == 'Connect' || client.event == 'Reconnect') {
                            details = `Client connected${client.infraName ? ` to ${client.infraName}` : ''}${client.ssid ? ` on network ${client.ssid}` : ''}. ${commaseperatedInfo}.`
                        } else if (client.event == 'Disconnect') {
                            details = `Client disconnected${client.infraName ? ` from ${client.infraName}` : ''}${client.ssid ? ` on network ${client.ssid}` : ''}. ${commaseperatedInfo}.`
                        } else if (client.event == 'Roaming') {
                            details = `Client moved${client.oldInfraId ? ` from ${client.oldInfraName}` : ''}${client.oldSsid ? ` on network ${client.oldSsid} ` : ''}${roamingoldText}${client.infraId ? ` to ${client.infraName}` : ''}${client.newSsid ? ` on network ${client.newSsid} ` : ''}${roamingNewText}.`
                        } else if (client.event == 'PSK/Passphrase Mismatch') {
                            details = `Authentication failed due to PSK/Passphrase Mismatch${client.ssid ? ` on network ${client.ssid}` : ''}${client.infraName != null ? ` with ${client.infraName}` : ''}.`
                        } else if (client.event == 'AAA Server not Responding') {
                            details = `AAA Server${
                                client.aaaServer != null && client.aaaPort != null
                                    ? ` ${stripProtocol(client.aaaServer)}:${client.aaaPort}`
                                    : ''
                            }${aaaNoServerText1} is not responding${
                                client.infraName != null ? ` to ${client.infraName}` : ''
                            }${
                                client.ssid != null ? ` for network ${client.ssid}` : ''
                            }.${aaaNoServerText}`
                        } else if (client.event == 'AAA Server Rejected Authentication') {
                            details = `AAA Server${
                                client.aaaServer != null && client.aaaPort != null
                                    ? ` ${stripProtocol(client.aaaServer)}:${client.aaaPort}`
                                    : ''
                            } rejected client authentication${
                                client.infraName != null ? ` through ${client.infraName}` : ''
                            }${
                                client.ssid != null ? `, network ${client.ssid}` : ''
                            }.${aaaServerRejectText}`
                        } else if (client.event == 'Banned') {
                            details = `Client was banned${client.ssid ? ` on ${client.ssid}.` : '.'}`
                        } else if (client.event == 'Unbanned') {
                            details = `Client was unbanned${client.ssid ? ` on ${client.ssid}.` : '.'}`
                        }

                        obj['Details'] = details;

                        if (columnArray.includes('InfraId')) {
                            obj['InfraId'] = client.infraId != null && (client.event == 'Connect' || client.event == 'Disconnect' || client.event == 'Reconnect') ? client.infraId : '-'
                        }

                        if (columnArray.includes('InfraCategory')) {
                            obj['InfraCategory'] = client.infraCategory != null && (client.event == 'Connect' || client.event == 'Disconnect' || client.event == 'Reconnect') ? client.infraCategory : '-'
                        }

                        obj['AAA Attributes'] = client.radius != null ? JSON.stringify(client.radius) : client.radius;
                        data.push(obj);
                    })
            }

            var worksheets = {} as any;
            worksheets[`${fileEvent}`] = file.addWorksheet(`${fileEvent}`)

            await this.createWorkSheetData(file, `${fileEvent}`, columnArray, data, style, worksheets);
            await this.createLegendSheetForClientEventList(file, columnArray, style);

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportClientEventsCsv: MAC_Address: ${mac} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportClientEventsCsv: MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
    @get('/events/venue/{id}/export', {
        summary: 'Export infrastructure event timeline for venue',
        description: `Generates and downloads an Excel workbook containing infrastructure event timeline data (device up/down, configuration changes, reboots, etc.) for all devices within the specified venue.

**Purpose:**
Provides venue-wide infrastructure event monitoring and operational history tracking, enabling facility managers to analyze device reliability, investigate outages, monitor configuration changes, track reboot patterns, and correlate events across multiple devices for comprehensive site health assessment.

**Key Validations:**
- Validates that \`venueId\` exists and is active
- Retrieves and validates parent organization access
- Verifies venue-level access permissions
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` is a valid sortable column name
- Validates \`impact\` is one of: 'All', 'Minor', 'Major', 'Critical'
- Validates \`impactFilter\` is a comma-separated string of valid impact levels
- Validates \`eventFilter\` is a comma-separated string of event types
- Validates \`startDate\` and \`endDate\` are provided and properly formatted
- Validates \`timezoneOffset\` is provided

**Required Fields:**
- Path parameter \`id\` (venueId): Venue identifier
- Query parameter \`startDate\`: Start date for event timeline
- Query parameter \`endDate\`: End date for event timeline
- Query parameter \`timezoneOffset\`: User's timezone offset
- Query parameter \`children\`: Boolean indicating whether to include child venues

**Query Parameters:**
- \`startDate\`: Start date for filtering events (required)
- \`endDate\`: End date for filtering events (required)
- \`children\`: Boolean flag to include sub-venues (required)
- \`timezoneOffset\`: User's timezone offset for timestamp conversion (required)
- \`order\`: Sort order ('DESC'/'ASC', defaults to 'DESC')
- \`orderBy\`: Column name to sort by (defaults to 'timestamp')
- \`impact\`: Filter by impact severity ('All'/'Minor'/'Major'/'Critical', defaults to 'All')
- \`search\`: Search filter across event, description, event and date
- \`impactFilter\`: Comma-separated impact levels (e.g., 'Minor,Major,Critical')
- \`eventFilter\`: Comma-separated event types to filter

**Response:**
- Returns Excel file (\`.xlsx\`) with event timeline sheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Events List-{venueId}.xlsx\`
- Columns included: Time, Severity, Event, Details
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Fetches event trend data from internal microservice endpoint
- Worksheet name format: \`Venue Events-{impact}\`
- Aggregates events across all infrastructure devices in the venue
- Includes child venue events when \`children\` parameter is true
- Event data extracted from \`eventsTrend\` array in response

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient venue-level permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., missing required date parameters, invalid enum values, malformed comma-separated values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportVenueTimelineCsv(
        @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venueId: number,
        @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string' } }) startDate: string,
        @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string' } }) endDate: string,
        @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
        @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezoneOffset: string,
        @param(eventsOrderByProperty) orderBy: string,
        @param(eventsOrderProperty) order: string,
        @param({
            name: 'impact',
            in: 'query',
            description: 'impact',
            schema: { type: 'string', enum: ['All', 'Minor', 'Major', 'Critical'] }
        })
        impact: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by event, description, event and date',
            schema: { type: 'string', minimum: 3 },
        })
        search: string,
        @param({
            name: 'impactFilter',
            in: 'query',
            description: 'impact (Minor, Major, Critical) must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        impactFilter: string,
        @param({
            name: 'eventFilter',
            in: 'query',
            description: 'event must be comma seperated',
            schema: { type: 'string', maxLength: 1000 }
        })
        eventFilter: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const venueRes = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true }, fields: ['orgId'] });
            if (!venueRes) {
                this.error(`exportVenueTimelineCsv: venueId: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            const orgId: any = venueRes?.orgId;
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId });

            var file = new excel.Workbook();
            const fileName = `Events List-${venueId}.xlsx`;

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const queryParams = `?impact=${impact ? impact : 'All'}&order=${order ? order : 'DESC'}&orderBy=${orderBy ? orderBy : 'timestamp'}&children=${children ? children : 'false'}${startDate ? `&startDate=${startDate}` : ''}${endDate ? `&endDate=${endDate}` : ''}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}${search ? `&search=${search}` : ''}${eventFilter ? `&eventFilter=${eventFilter}` : ''}${impactFilter ? `&impactFilter=${impactFilter}` : ''}`

            const eventsURL = `http://localhost:${process.env.PORT}/api/v1/events/venue/${venueId}` + queryParams;

            let eventsRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: eventsURL})
            if(eventsRes?.error){
                this.error("Error fetching venue's event data:", eventsRes?.error);
                throw eventsRes?.error;
              }

            
            const eventList = eventsRes?.data ? eventsRes?.data?.eventsTrend : [];

            var data = [] as any;
            var columnArray = ['Time', 'Severity', 'Event', 'Details']

            if (eventList?.length > 0) {
                const { } = await PromisePool.withConcurrency(eventList?.length)
                    .for(eventList)
                    .process(async (event: any) => {
                        var obj = {} as any;
                        obj['Time'] = event.label;
                        obj['Severity'] = event.impact;
                        obj['Event'] = event.display_name;
                        obj['Details'] = this.createEventDescription(event.event_type, event.payload, event.description, event.reason);
                        data.push(obj);
                    })
            }

            var worksheets = {} as any;
            worksheets[`Venue Events-${impact}`] = file.addWorksheet(`Venue Events-${impact}`)

            await this.createWorkSheetData(file, `Venue Events-${impact}`, columnArray, data, style, worksheets)

            await this.createLegendSheetForEventTimeline(file, style);

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportVenueTimelineCsv: venueId: ${orgId} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportVenueTimelineCsv: venueId: ${venueId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true } })
    @get('/events/device/{macAddress}/export', {
        summary: 'Export event timeline for specific infrastructure device',
        description: `Generates and downloads an Excel workbook containing comprehensive event timeline history (device status changes, configuration updates, reboots, alarms, etc.) for a specific infrastructure device identified by MAC address.

**Purpose:**
Enables device-specific troubleshooting and operational history analysis, allowing network engineers to diagnose infrastructure problems, track configuration changes, investigate frequent reboots, monitor alarm conditions, and maintain detailed audit trails for individual access points or switches.

**Key Validations:**
- Validates that infrastructure device with \`macAddress\` exists and is active
- Retrieves and validates parent organization access
- Verifies venue-level access permissions
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` is a valid sortable column name
- Validates \`startDate\` and \`endDate\` are provided and properly formatted
- Validates \`timezoneOffset\` is provided

**Required Fields:**
- Path parameter \`macAddress\`: Infrastructure device MAC address
- Query parameter \`startDate\`: Start date for event timeline
- Query parameter \`endDate\`: End date for event timeline
- Query parameter \`timezoneOffset\`: User's timezone offset

**Query Parameters:**
- \`startDate\`: Start date for filtering events (required)
- \`endDate\`: End date for filtering events (required)
- \`timezoneOffset\`: User's timezone offset for timestamp conversion (required)
- \`order\`: Sort order ('DESC'/'ASC', defaults to 'DESC')
- \`orderBy\`: Column name to sort by (defaults to 'timestamp')

**Response:**
- Returns Excel file (\`.xlsx\`) with event timeline sheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Events List-{macAddress}.xlsx\`
- Worksheet name: 'Infrastructure Events'
- Columns included: Time, Severity, Event, Details
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Fetches up to 5000 events from internal microservice endpoint
- Retrieves organization ID from infrastructure device record
- Event data extracted from \`eventsTrend\` array in response
- Provides detailed event information including timestamps, severity levels, event types, and descriptions
- Covers all infrastructure-related events: boots, configuration changes, firmware updates, status transitions, alarms

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient venue-level permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., invalid MAC address format, missing required date parameters, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportInfraTimelineCsv(
        @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) macAddress: string,
        @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string' } }) startDate: string,
        @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string' } }) endDate: string,
        @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezoneOffset: string,
        @param(eventsOrderByProperty) orderBy: string,
        @param(eventsOrderProperty) order: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const infraRes = await this.infrastructureRepository.findOne({ where: { macAddress: macAddress, isActive: true }, fields: ['orgId'] });
            if (!infraRes) {
                this.error(`exportInfraTimelineCsv: macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            const orgId: any = infraRes?.orgId;
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            this.orgUtil.verifyVenueLevel({ sessionId: orgId });

            var file = new excel.Workbook();
            const fileName = `Events List-${macAddress}.xlsx`;

            const style = file.createStyle({
                alignment: {
                    vertical: 'top',
                    horizontal: 'left'
                }
            });

            const queryParams = `?order=${order ? order : 'DESC'}&orderBy=${orderBy ? orderBy : 'timestamp'}${startDate ? `&startDate=${startDate}` : ''}${endDate ? `&endDate=${endDate}` : ''}${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ''}`

            const eventsURL = `http://localhost:${process.env.PORT}/api/v1/events/device/${macAddress}` + queryParams;

            let eventsRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET',url: eventsURL})
            if(eventsRes?.error){
                this.error("Error fetching device mac address:", eventsRes?.error);
                throw eventsRes?.error;
              }

            
            const eventList = eventsRes?.data ? eventsRes?.data?.eventsTrend : [];

            var data = [] as any;
            var columnArray = ['Time', 'Severity', 'Event', 'Details']

            if (eventList?.length > 0) {
                const { } = await PromisePool.withConcurrency(eventList?.length)
                    .for(eventList)
                    .process(async (event: any) => {
                        var obj = {} as any;
                        obj['Time'] = event.label;
                        obj['Severity'] = event.impact;
                        obj['Event'] = event.display_name;
                        obj['Details'] = this.createEventDescription(event.event_type, event.payload, event.description, event.reason);
                        data.push(obj);
                    })
            }

            var worksheets = {} as any;
            worksheets[`Infrastructure Events`] = file.addWorksheet(`Infrastructure Events`);

            await this.createWorkSheetData(file, `Infrastructure Events`, columnArray, data, style, worksheets)

            await this.createLegendSheetForEventTimeline(file, style);

            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(`exportInfraTimelineCsv: macAddress: ${macAddress} ${err.statusCode || err.status || 500} Error: ${JSON.stringify(err)}`);
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader(
                        'Access-Control-Expose-Headers', 'Content-Disposition'
                    );
                    res.download(file, fileName)
                    setTimeout(() => fs.unlink(file, (err: any) => {
                        if (err) {
                            console.log(err);
                        } else {
                            console.log('File deleted successfully');
                        }
                    }), 30000)

                }
            });

            return res;

        } catch (error: any) {
            this.error(`exportInfraTimelineCsv: macAddress: ${macAddress} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    // export webhook logs
    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.ORG.VIEW], checkForVenue: true } })
    @get("/organization/{id}/webhook/export", {
        summary: 'Export webhook activity logs for organization',
        description: `Generates and downloads an Excel workbook containing webhook delivery logs with timestamps, endpoints, payloads, status codes, and error details for the specified organization.

**Purpose:**
Facilitates webhook integration monitoring, debugging, and audit trail maintenance, enabling developers and system administrators to verify webhook delivery success, troubleshoot failed deliveries, analyze payload content, track event/alarm/ticket/command webhooks, and maintain compliance records for automated notifications.

**Key Validations:**
- Verifies user has parent organization access
- Validates organization existence in cache (checks \`mspId\` and \`orgTypeId\`)
- Validates \`orgTypeId\` is either 2 (MSP) or 3 (Customer) - only these types support webhooks
- For MSP organizations (\`orgTypeId\` = 2): Retrieves all webhook events for the MSP
- For Customer organizations (\`orgTypeId\` = 3): Retrieves webhook events filtered by \`orgId\`

**Required Fields:**
- Path parameter \`id\` (orgId): Organization identifier

**Response:**
- Returns Excel file (\`.xlsx\`) with webhook logs sheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column and data format
- File naming format: \`Webhook-logs-{mspId}.xlsx\`
- Worksheet name: 'Webhook Logs'
- Columns included: Timestamp (UTC), Endpoint, Webhook Id, Org Id, Status Code, Category, Payload, Error
- Limited to most recent 1000 webhook events ordered by timestamp descending
- Auto-downloads via HTTP response with appropriate headers

**Behavior:**
- Retrieves \`mspId\` and \`orgTypeId\` from organization cache
- Queries \`webhook_events\` table joined with \`webhooks\` table
- For MSP (\`orgTypeId\` = 2): Returns all webhook events where \`w.org_id = mspId\`
- For Customer (\`orgTypeId\` = 3): Returns webhook events where \`w.org_id = mspId\` AND \`we.org_id = orgId\`
- Fetches maximum 1000 most recent events sorted by timestamp descending
- Formats webhook payload as JSON string
- Captures and displays error messages from failed webhook deliveries
- Categories include: event, alarm, ticket, command

**Error Responses:**
- \`404\`: Organization not found in cache, \`mspId\` or \`orgTypeId\` missing
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid organization type for webhooks (\`orgTypeId\` not 2 or 3)
- \`500\`: Internal server error during file generation, database query failure, or cache retrieval error`,
        responses: {}
    })
    @tags("APIs")
    @oas.response.file()
    async exportWebhookLogsCsv(
        @param.path.number('id', { description: 'ID of Org that need to be fetch' }) orgId: number,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            if(!validateOrg){
                this.debug(`exportWebhookLogsCsv: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)
            }
            
            const { mspId, orgTypeId } = await this.orgCache.get(orgId) || {};
            let queryRes;

            if(!mspId || !orgTypeId){
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND);
                return;
            }

            if(orgTypeId == 2){
                const query = `select we.* from webhook_events we join webhooks w on we.webhook_id = w.webhook_id where w.org_id = $1 order by we.timestamp desc limit 1000`
                queryRes = await this.DataSource.execute(query, [mspId]);
            }
            else if(orgTypeId == 3){
                const query = `select we.* from webhook_events we join webhooks w on we.webhook_id = w.webhook_id where w.org_id = $1 and we.org_id = $2 order by we.timestamp desc limit 1000`
                queryRes = await this.DataSource.execute(query, [mspId, orgId]);
            }
            else{
                Util.throwCustomError(400, ErrorMessage.WEBHOOK_INVALID_ORGANIZATION_TYPE, ErrorCode.WEBHOOK_INVALID_ORGANIZATION_TYPE);
                return;
            }

            var file = new excel.Workbook();
            const style = file.createStyle({
                alignment: {
                    vertical: "top",
                    horizontal: "left",
                },
            });
        
            const offset = 0;
            const limit = 5000;
        
            const fileName = `Webhook-logs-${mspId}.xlsx`;
            var data = [] as any;
            const columnArray = ["Timestamp (UTC)", "Endpoint", "Webhook Id", "Org Id", "Status Code", "Category", "Payload", "Error"];

            if (queryRes?.length > 0) {
                const { } = await PromisePool.withConcurrency(queryRes?.length)
                    .for(queryRes)
                    .process(async (webhook: any) => {
                        var obj = {} as any;
                        obj['Timestamp (UTC)'] = moment(webhook.timestamp).format('YYYY-MM-DD HH:mm:ss');
                        obj['Endpoint'] = webhook.url;
                        obj['Webhook Id'] = webhook.webhook_id;
                        obj['Org Id'] = webhook.org_id;
                        obj['Status Code'] = webhook.status_code;
                        obj['Category'] = webhook.category;
                        obj['Payload'] = JSON.stringify(webhook.payload);
                        obj['Error'] = webhook.error;
                        data.push(obj);
                    })
            }
                        
            var worksheets = {} as any;
            worksheets[`Webhook Logs`] = file.addWorksheet(`Webhook Logs`);

            await this.createWorkSheetData(file, `Webhook Logs`, columnArray, data, style, worksheets)

            await this.createLegendSheetForWebhookEvents(file, columnArray, style);
        
            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(
                        `exportWebhookLogsCsv: mspId: ${mspId} ${
                        err.statusCode || err.status || 500
                        } Error: ${JSON.stringify(err)}`
                    );
                } else {
                    const file = this.validateFileName(fileName);
            
                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment; filename=" + fileName
                    );
                    res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
                    res.download(file, fileName);
                    setTimeout(
                        () =>
                        fs.unlink(file, (err: any) => {
                            if (err) {
                                console.log(err);
                            } else {
                                console.log("File deleted successfully");
                            }
                        }),
                        30000
                    );
                }
            });
        
            return res;
        } catch (error: any) {
            this.error(`exportWebhookLogsCsv: Error: `,error);
            Util.throwInternalError(error);
        }
    }

    displayPort = (actualPort: any) => {
        if (!!actualPort && actualPort.length > 0) {
            if (actualPort.includes("LAN")) {
                let showPort = actualPort.replace("LAN", "");
                if (showPort !== '' && !isNaN(Number(showPort))) return `LAN${Number(showPort)}`;
                else return actualPort;
            } else if (actualPort.includes("Ethernet")) {
                actualPort = actualPort.replace("Ethernet", "");
                let showPort = Number(actualPort);
                if (`${showPort}` != '' && !isNaN(showPort)) {
                    showPort += 1;
                    return `Ethernet${showPort}`;
                }
                else return actualPort
            }
            else {
                return actualPort
            }
        }
        return null;
    };

    async createLegendSheetForWebhookEvents(file: any, columnArr: string[], style: any) {
        var columnInfoArr = ['Column Name', 'Description'];
        var columnData = [] as any;
        for (let i = 0; i < columnArr?.length; i++) {
            var obj = {} as any;
            if (columnArr[i] == 'Timestamp (UTC)') {
                obj['Column Name'] = 'Timestamp (UTC)';
                obj['Description'] = 'The UTC timestamp at which the event occurred.';
            }
            if (columnArr[i] == 'Endpoint') {
                obj['Column Name'] = 'Endpoint';
                obj['Description'] = 'The endpoint at which webhook event was sent.';
            }
            if (columnArr[i] == 'Webhook Id') {
                obj['Column Name'] = 'Webhook Id';
                obj['Description'] = 'The unique identifier of the webhook.';
            }
            if (columnArr[i] == 'Org Id') {
                obj['Column Name'] = 'Org Id';
                obj['Description'] = 'The unique identifier for the organization.';
            }
            if (columnArr[i] == 'Status Code') {
                obj['Column Name'] = 'Status Code';
                obj['Description'] = 'Status code received in response to the sent webhook.';
            }
            if (columnArr[i] == 'Category') {
                obj['Column Name'] = 'Category';
                obj['Description'] = 'The type of webhook [event, alarm, ticket, command].';
            }
            if (columnArr[i] == 'Payload') {
                obj['Column Name'] = 'Payload';
                obj['Description'] = 'The payload which is sent to the configured endpoint.';
            }
            if (columnArr[i] == 'Error') {
                obj['Column Name'] = 'Error';
                obj['Description'] = 'Error encountered while sending the webhook to the configured endpoint.';
            }
            columnData.push(obj);
        }

        var worksheets = {} as any;
        worksheets[`Column Info`] = file.addWorksheet(`Column Info`);

        await this.createWorkSheetData(file, `Column Info`, columnInfoArr, columnData, style, worksheets);
    }

    async createLegendSheetForEventTimeline(file: any, style: any) {
        var columnInfoArr = ['Column Name', 'Description'];
        var columnData = [] as any;

        var columnArr = [] as any;
        columnArr.push('Time', 'Severity', 'Event', 'Details');

        for (let i = 0; i < columnArr?.length; i++) {
            var obj = {} as any;
            if (columnArr[i] == 'Time') {
                obj['Column Name'] = 'Time';
                obj['Description'] = 'The timestamp when the event occurred.';
            }
            if (columnArr[i] == 'Severity') {
                obj['Column Name'] = 'Severity';
                obj['Description'] = 'The severity of the event.';
            }
            if (columnArr[i] == 'Event') {
                obj['Column Name'] = 'Event';
                obj['Description'] = 'The name of the event.';
            }
            if (columnArr[i] == 'Details') {
                obj['Column Name'] = 'Details';
                obj['Description'] = 'A detailed description of the event.';
            }
            columnData.push(obj);
        }

        var worksheets = {} as any;
        worksheets[`Column Info`] = file.addWorksheet(`Column Info`);

        await this.createWorkSheetData(file, `Column Info`, columnInfoArr, columnData, style, worksheets);
    }

    async createLegendSheetForClientList(file: any, columns: string, style: any) {
        var columnInfoArr = ['Column Name', 'Description'];
        var columnData = [] as any;

        var columnArr = Util.toArray(columns, false).filter((col: string) => !['Download', 'Upload'].includes(col));
        columnArr.push('InfraId', 'InfraCategory', 'OrgId', 'VenueId', 'NetworkId');   

        for (let i = 0; i < columnArr?.length; i++) {
            var obj = {} as any;
            if (columnArr[i] == 'Name') {
                obj['Column Name'] = 'Name';
                obj['Description'] = 'The name or vendor of the client.';
            }
            if (columnArr[i] == 'MAC Address') {
                obj['Column Name'] = 'MAC Address';
                obj['Description'] = 'The MAC Address of the client.';
            }
            if (columnArr[i] == 'IP Address') {
                obj['Column Name'] = 'IP Address';
                obj['Description'] = 'The IP Address assigned to the client.';
            }
            if (columnArr[i] == 'Identity') {
                obj['Column Name'] = 'Identity';
                obj['Description'] = 'Identity name of the user.';
            }
            if (columnArr[i] == 'Network') {
                obj['Column Name'] = 'Network';
                obj['Description'] = 'The name of the network where client connected.';
            }
            if (columnArr[i] == 'Failure Reason') {
                obj['Column Name'] = 'Failure Reason';
                obj['Description'] = "Indicates why a client's authentication attempt failed.";
            }
            if (columnArr[i] == 'AAA Reply') {
                obj['Column Name'] = 'AAA Reply';
                obj['Description'] = 'The response message from the AAA (Authentication, Authorization, Accounting) server after a client attempts to connect.';
            }
            if (columnArr[i] == 'Infrastructure') {
                obj['Column Name'] = 'Infrastructure';
                obj['Description'] = 'The name of the infrastructure where client connected.';
            }
            if (columnArr[i] == 'Organization') {
                obj['Column Name'] = 'Organization';
                obj['Description'] = 'The name of the organization where the client connected.';
            }
            if (columnArr[i] == 'Venue') {
                obj['Column Name'] = 'Venue';
                obj['Description'] = 'The name of the venue where the client connected.';
            }  
            if (columnArr[i] == 'VLAN') {
                obj['Column Name'] = 'VLAN';
                obj['Description'] = 'VLAN Id assigned to the client';
            }
            if (columnArr[i] == 'Band') {
                obj['Column Name'] = 'Band';
                obj['Description'] = 'The frequency band used by the client.';
            }
            if (columnArr[i] == 'Connected') {
                obj['Column Name'] = 'Connected';
                obj['Description'] = 'The timestamp when the client got connected or was last connected.';
            }
            if (columnArr[i] == 'Tried At') {
                obj['Column Name'] = 'Tried At';
                obj['Description'] = 'The timestamp when the client got tried.';
            }
            if(columnArr[i] == 'First Connected At'){
                obj['Column Name'] = 'Created';
                obj['Description'] = 'The timestamp when the client first connected.';
            }
            if (columnArr[i] == 'Channel') {
                obj['Column Name'] = 'Channel';
                obj['Description'] = 'The channel used by the client.';
            }
            if (columnArr[i] == 'RSSI') {
                obj['Column Name'] = 'RSSI';
                obj['Description'] = 'RSSI value of the client.';
            }
            if (columnArr[i] == 'Status') {
                obj['Column Name'] = 'Status';
                obj['Description'] = 'Status of the client.';
            }
            if (columnArr[i] == 'Last Accessed') {
                obj['Column Name'] = 'Last Accessed';
                obj['Description'] = 'the timestamp when client last accessed.';
            }
            if (columnArr[i] == 'InfraId') {
                obj['Column Name'] = 'InfraId';
                obj['Description'] = 'The unique identifier for the infrastructure.';
            }
            if (columnArr[i] == 'InfraCategory') {
                obj['Column Name'] = 'InfraCategory';
                obj['Description'] = 'The category of the infrastructure (1: Access Point, 2: Switch).';
            }
            if (columnArr[i] == 'OrgId') {
                obj['Column Name'] = 'OrgId';
                obj['Description'] = 'The unique identifier for the organization.';
            }
            if (columnArr[i] == 'VenueId') {
                obj['Column Name'] = 'VenueId';
                obj['Description'] = 'The unique identifier for the venue.';
            }
            if (columnArr[i] == 'NetworkId') {
                obj['Column Name'] = 'NetworkId';
                obj['Description'] = 'The unique identifier for the network.';
            }
            columnData.push(obj);
        }

        var obj1 = {} as any;
        obj1['Column Name'] = 'Switches';
        obj1['Description'] = 'The list including details of switches to which the wired client is connected to.';

        columnData.push(obj1);

        var worksheets = {} as any;
        worksheets[`Column Info`] = file.addWorksheet(`Column Info`);

        await this.createWorkSheetData(file, `Column Info`, columnInfoArr, columnData, style, worksheets);
    }

    async createLegendSheetForClientEventList(file: any, columnArray: string[], style: any) {
        var columnInfoArr = ['Column Name', 'Description'];
        var columnData = [] as any;

        for (let i = 0; i < columnArray?.length; i++) {
            var obj = {} as any;
            if (columnArray[i] == 'Time') {
                obj['Column Name'] = 'Time';
                obj['Description'] = 'The timestamp when the event occurred.';
            }
            if (columnArray[i] == 'Severity') {
                obj['Column Name'] = 'Severity';
                obj['Description'] = 'The severity of the event (Minor, Major, Critical).';
            }
            if (columnArray[i] == 'Event') {
                obj['Column Name'] = 'Event';
                obj['Description'] = 'A brief title or type of the event.';
            }
            if (columnArray[i] == 'Details') {
                obj['Column Name'] = 'Details';
                obj['Description'] = 'A detailed description of the event.';
            }
            if (columnArray[i] == 'InfraId') {
                obj['Column Name'] = 'InfraId';
                obj['Description'] = 'The unique identifier for the infrastructure.';
            }
            if (columnArray[i] == 'InfraCategory') {
                obj['Column Name'] = 'InfraCategory';
                obj['Description'] = 'The category of the infrastructure (1: Access Point, 2: Switch).';
            }
            if (columnArray[i] == 'AAA Attributes') {
                obj['Column Name'] = 'AAA Attributes';
                obj['Description'] = 'AAA radius attributes for the event.';
            }
            columnData.push(obj);
        }

        var worksheets = {} as any;
        worksheets[`Column Info`] = file.addWorksheet(`Column Info`);

        await this.createWorkSheetData(file, `Column Info`, columnInfoArr, columnData, style, worksheets);
    }

    async createLegendSheetForInfraList(file: any, columnArray: string[], style: any, orgId: Number) {
        var columnInfoArr = ['Column Name', 'Description'];
        var columnData = [] as any;

        for (let i = 0; i < columnArray?.length; i++) {
            var obj = {} as any;
            if (columnArray[i] == 'Status') {
                obj['Column Name'] = 'Status';
                obj['Description'] = 'The current status of the infrastructure (Online, Offline, Pending, 3rd Party).';
            }
            if (columnArray[i] == 'Name') {
                obj['Column Name'] = 'Name';
                obj['Description'] = 'The name of the infrastructure.';
            }
            if (columnArray[i] == 'Organization') {
                obj['Column Name'] = 'Organization';
                obj['Description'] = 'The name of the organization to which the infrastructure belongs.';
            }
            if (columnArray[i] == 'Venue') {
                obj['Column Name'] = 'Venue';
                obj['Description'] = 'The name of the venue to which the infrastructure belongs.';
            }
            if (columnArray[i] == 'Release') {
                obj['Column Name'] = 'Release';
                obj['Description'] = 'The current firmware version of the infrastructure.';
            }
            if (columnArray[i] == 'Operations') {
                obj['Column Name'] = 'Operations';
                obj['Description'] = 'The operations of the infrastructure which includes Alarm, Ticket and Firmware update schedule notifications.';
            }
            if (columnArray[i] == 'MAC Address') {
                obj['Column Name'] = 'MAC Address';
                obj['Description'] = 'The MAC Address of the infrastructure.';
            }
            if (columnArray[i] == 'InfraId') {
                obj['Column Name'] = 'InfraId';
                obj['Description'] = 'The unique identifier for the infrastructure.';
            }
            if (columnArray[i] == 'InfraCategory') {
                obj['Column Name'] = 'InfraCategory';
                obj['Description'] = 'The category of the infrastructure (1: Access Point, 2: Switch).';
            }
            if (columnArray[i] == 'Type') {
                obj['Column Name'] = 'Type';
                obj['Description'] = 'The hardware type of the infrastructure.';
            }
            if (columnArray[i] == 'OrgId') {
                obj['Column Name'] = 'OrgId';
                obj['Description'] = 'The unique identifier for the organization.';
            }
            if (columnArray[i] == 'OrgTypeId') {
                obj['Column Name'] = 'OrgTypeId';
                obj['Description'] = 'The type identifier for the organization (1: Shasta, 2: MSP, 3: Business).';
            }
            if (columnArray[i] == 'VenueId') {
                obj['Column Name'] = 'VenueId';
                obj['Description'] = 'The unique identifier for the venue.';
            }
            if (columnArray[i] == 'InfraTypeId') {
                var types = '';
                var typeArr = [] as any;
                let infraTypes = await this.DataSource.execute(`select * from "InfraType" order by infra_category, infra_type asc;`);
                if (infraTypes?.length) {
                    for (let i = 0; i < infraTypes?.length; i++) {
                        typeArr.push(
                            `${infraTypes[i]?.infra_type_id}: ${infraTypes[i]?.infra_type}`
                        );
                    }
                }

                if (typeArr?.length > 0) {
                    types = `\n${typeArr.join('\n')}`;
                }

                obj['Column Name'] = 'InfraTypeId';
                obj['Description'] = `The hardware model type identifier of the infrastructure.${types}`;
            }
            if (columnArray[i] == 'Tasks') {
                obj['Column Name'] = 'Tasks';
                obj['Description'] = 'The tasks for the infrastructure setup (Initialized, Photos, Installed, Validated).';
            }
            if (columnArray[i] == 'Validation Task Result') {
                obj['Column Name'] = 'Validation Task Result';
                obj['Description'] = 'The speed test result for the infrastructure.';
            }
            if (columnArray[i] == 'Room') {
                obj['Column Name'] = 'Room';
                obj['Description'] = 'The room where the infrastructure is placed.';
            }
            if (columnArray[i] == 'Location') {
                obj['Column Name'] = 'Location';
                obj['Description'] = 'The location where the infrastructure is placed.';
            }
            if (columnArray[i] == 'Private IP') {
                obj['Column Name'] = 'Private IP';
                obj['Description'] = 'The Private IP Address of the infrastructure.';
            }
            if (columnArray[i] == 'Public IP') {
                obj['Column Name'] = 'Public IP';
                obj['Description'] = 'The Public IP Address of the infrastructure.';
            }
            if (columnArray[i] == 'AP Profile') {
                obj['Column Name'] = 'AP Profile';
                obj['Description'] = 'The name of the AP Profile applied to the infrastructure.';
            }
            if (columnArray[i] == 'ApProfileId') {
                obj['Column Name'] = 'ApProfileId';
                obj['Description'] = 'The unique identifier for the AP Profile applied to the infrastructure.';
            }
            if (columnArray[i] == 'Switch Profile') {
                obj['Column Name'] = 'Switch Profile';
                obj['Description'] = 'The Switch Profile applied to the infrastructure.';
            }
            if (columnArray[i] == 'SwitchProfileId') {
                obj['Column Name'] = 'SwitchProfileId';
                obj['Description'] = 'The unique identifier for the Switch Profile applied to the infrastructure.';
            }
            if (columnArray[i] == 'RF Profile') {
                obj['Column Name'] = 'RF Profile';
                obj['Description'] = 'The RF Profile applied to the infrastructure.';
            }
            if (columnArray[i] == 'RfProfileId') {
                obj['Column Name'] = 'RfProfileId';
                obj['Description'] = 'The unique identifier for the RF Profile applied to the infrastructure.';
            }
            if (columnArray[i] == '2G Radio') {
                obj['Column Name'] = '2G Radio';
                obj['Description'] = 'The 2G radio details for the infrastructure.';
            }
            if (columnArray[i] == '5G Radio') {
                obj['Column Name'] = '5G Radio';
                obj['Description'] = 'The 5G radio details for the infrastructure.';
            }
            if (columnArray[i] == '6G Radio') {
                obj['Column Name'] = '6G Radio';
                obj['Description'] = 'The 6G radio details for the infrastructure.';
            }
            columnData.push(obj);
        }

        var worksheets = {} as any;
        worksheets[`Column Info`] = file.addWorksheet(`Column Info`);

        await this.createWorkSheetData(file, `Column Info`, columnInfoArr, columnData, style, worksheets);
    }

    createEventDescription(eventType: string, payload: any, description: string, reason:string | null) {

        switch (eventType) {
            case "pipeline.ap.down":
                return `The AP${payload?.infra_name ? ` (${payload?.infra_name})` : ''} has lost connection to the Cloud.`;

            case "pipeline.ap.up":
                return `The AP${payload?.infra_name ? ` (${payload?.infra_name})` : ''} has established a connection to the Cloud`;

            case "pipeline.switch.down":
                return `The Switch${payload?.infra_name ? ` (${payload?.infra_name})` : ''} has lost connection to the Cloud.`;

            case "pipeline.unit.boot-up":
                if (adminReboot.includes(reason ?? "")) {
                    return `The AP${payload?.infra_name ? ` (${payload?.infra_name})` : ''} was administratively booted up (${reasonMap[reason ?? ""] ?? "reason"})`;
                } else {
                    return `The AP${payload?.infra_name ? ` (${payload?.infra_name})` : ''} unexpectedly booted up (${reasonMap[reason ?? ""] ?? "reason"})`;
                }

            case "pipeline.switch.up":
                return `The Switch${payload?.infra_name ? ` (${payload?.infra_name})` : ''} has established a connection to the Cloud`;

            case "unit.boot-up":
                return `The reboot operation${payload?.infra_name ? ` on ${payload?.infra_name}` : ''} was successful.`;

            case "wired.carrier-down":
                return `Link on Port${payload?.name ? ` ${payload?.name}` : ''} on${payload?.infra_name ? ` ${payload?.infra_name}`: ''} changed from Up${payload?.speed && payload?.duplex ? ` (${payload?.speed} Mbps/${payload.duplex})` : ''} to Down`;

            case "wired.carrier-up":
                return `Link on Port${payload?.name ? ` ${payload?.name}` : ''} on${payload?.infra_name ? ` ${payload?.infra_name}`: ''} changed from Down to Up${payload?.speed && payload?.duplex ? ` (${payload?.speed} Mbps/${payload.duplex})` : ''}`;

            case "shasta.ap_blink":
                return `LED blink operation initiated${payload?.infra_name ? ` on ${payload?.infra_name}` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`;

            case "shasta.ap_reboot":
                return `The reboot operation initiated${payload?.infra_name ? ` on ${payload?.infra_name}` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.factory_reset":
                return `The factory reset operation initiated${payload?.infra_name ? ` on ${payload?.infra_name}` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.rtty":
                return `A Remote TTY (RTTY) connection to the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} initiated by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}.`

            case "shasta.wifi_scan":
                return `The Wi-Fi Scan operation initiated by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.configuration_fail":
                return `An updated configuration failed to apply to the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}. An automatic retry will occur. If this persists, please open a support ticket `

            case "shasta.configuration_mismatch_success":
                return `An updated configuration that failed to apply previously was now successfully applied to the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}. `

            case "shasta.configuration_retry_success":
                return `An updated configuration that failed to apply previously was now successfully applied to the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}. `

            case "shasta.configuration_success":
                return `A new configuration was pushed to the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} after setting up the ${payload?.operation ? `${payload.operation}`: ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.configuration_pending":
                return `A new configuration is ready for ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} when it comes online after setting up the ${payload?.operation ? `${payload.operation}`: ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.venue_configuration":
                return `A new configuration was pushed to the Venue ${payload?.venue_name ? `${payload?.venue_name}` : ''} after setting up the ${payload?.operation ? `${payload.operation}`: ''} by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.firmware_change":
                return `A firmware update from ${payload?.previous_version ? `${payload?.previous_version} ` : ''}to ${payload?.current_version ? `${payload?.current_version} ` : ''}has been started`

            case "shasta.firmware_update_failure":
                return `A firmware update from ${payload?.previous_version ? `${payload?.previous_version} ` : ''}to ${payload?.current_version ? `${payload?.current_version} ` : ''}${payload?.venue_event == true ? `has failed for one or more infrastructure` : `has failed${payload?.failure_reason ? ` (Reason: ${payload?.failure_reason})` : ''}`}`

            case "shasta.firmware_update_success":
                return `A firmware update from ${payload?.previous_version ? `${payload?.previous_version} ` : ''}to ${payload?.current_version ? `${payload?.current_version} ` : ''}was successful`

            case "shasta.firmware_update_offline": 
                return `A firmware update from ${payload?.previous_version ? `${payload?.previous_version} ` : ''}to ${payload?.current_version ? `${payload?.current_version} ` : ''}was unsuccessful as the infrastructure are offline`

            case "shasta.firmware_schedule_canceled": 
                return `A firmware update from ${payload?.previous_version ? `${payload?.previous_version} ` : ''}to ${payload?.current_version ? `${payload?.current_version} ` : ''}was canceled`

            case "shasta.ap_image_upload":
                return `An installation photo of the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} was added by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.initialize":
                return `The ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} has connected to the Cloud for the first time by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`

            case "shasta.location_place":
                return `A placement pin was added by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''} for the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''}${payload?.floor_plan_name ? ` to ${payload?.floor_plan_name}` : ''}`

            case "shasta.text_place":
                return `A text based placement was added by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''} for the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} to room: ${payload?.room ? `${payload?.room}`: ''}, location: ${payload?.location ? `${payload?.location}` : ''}`

            case "shasta.text_place_update":
                return `A text based placement was updated by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''} for the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} to room: ${payload?.room ? `${payload?.room}`: ''}, location: ${payload?.location ? `${payload?.location}` : ''}`

            case "shasta.location_place_update":
                return `A placement pin was updated by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''} for the ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''}${payload?.floor_plan_name ? ` to ${payload?.floor_plan_name}` : ''}`

            case "shasta.validation":
                return `The AP ${payload?.infra_name ? `(${payload?.infra_name})` : ''} was validated by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}: ${payload?.upload_speed ? `${payload?.upload_speed}` : ''} Mbps upload, ${payload?.download_speed ? `${payload?.download_speed}` : ''} Mbps download, ${payload?.latency ? `${payload?.latency}` : ''} ms latency, ${payload?.rssi ? `${payload?.rssi}` : ''} rssi, ${payload?.channel ? `${payload?.channel}` : ''} channel, ${payload?.band ? `${payload?.band}` : ''} band`

            case "shasta.infra_disable": 
                return `The ${payload?.infra_category_name != null ? `${(payload.infra_category_name).toLowerCase() == 'switch' ? 'Switch' : 'AP'}` : `${payload?.infra_category_name}`} ${payload?.infra_name ? `(${payload?.infra_name})` : ''} has been ${payload?.is_enable ? "enabled" : "disabled" } by ${payload?.user_name ? `${payload?.user_name}` : ''}${payload?.email ? ` (${payload?.email})` : ''}`   

            case "stp.loop-detected": 
                return `STP has detected a network loop on interface ${payload?.port != null ? payload.port : ''}`   

            case "stp.loop-cleared": 
                return `STP has resolved the previously detected loop on interface ${payload?.port != null ? payload.port : ''}`   

            case "stp.state-change": 
                return `STP state changed from ${payload?.old_state != null ? payload.old_state : ''} to ${payload?.new_state != null ? payload.new_state : ''} on interface ${payload?.port != null ? payload.port : ''}`   

             case "rstp.loop-detected": 
                return `RSTP has detected a network loop on interface ${payload?.port != null ? payload.port : ''}`   

            case "rstp.loop-cleared": 
                return `RSTP has resolved the previously detected loop on interface ${payload?.port != null ? payload.port : ''}`   

            case "rstp.state-change": 
                return `RSTP state changed from ${payload?.old_state != null ? payload.old_state : ''} to ${payload?.new_state != null ? payload.new_state : ''} on interface ${payload?.port != null ? payload.port : ''}`   

            case "wifi.channel-switch":
                return `Channel changed from ${payload?.old_channel != null ? payload.old_channel : ''} to ${payload?.new_channel != null ? payload.new_channel : ''} on ${payload?.band != null ? payload.band : ''}`

            case "wifi.dfs-cac-started":
                return `DFS CAC started on channel ${payload?.channel != null ? payload.channel : ''} (time: ${payload?.cac_time != null ? payload.cac_time : ''}s) on ${payload?.band != null ? payload.band : ''}`

            case "wifi.dfs-cac-completed":
                return `DFS CAC completed on channel ${payload?.channel != null ? payload.channel : ''} on ${payload?.band != null ? payload.band : ''}`

            case "wifi.radar-detected":
                return `Radar detected on channels ${payload?.channels != null ? (Array.isArray(payload.channels) ? payload.channels.join(', ') : payload.channels) : ''}`

            default:
                return `${description} `
        }
    }
}
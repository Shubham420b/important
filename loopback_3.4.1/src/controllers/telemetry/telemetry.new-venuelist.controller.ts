import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, HttpErrors, oas, param, Request, Response, response, RestBindings, SchemaObject, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, venuestateQueryProperty, firmwareVersionQueryProperty, searchProperty, orderProperty, exportQueryProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository } from "../../repositories"
import { GraphService, OrgUtility, VenueBusinessGrid, VenueFlatGrid, VenueMSPGrid, VenueShastaGrid } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { alertsColumnProperty, alertTypeFilterNotificationProperty, createdDate, impactFilterNotificationProperty, infraIdAlertQueryProperty, notifcationListDetails, notificationCounts, notificationOrderByProperty, statusNotificationProperty, timezoneOffset, updatedDate, venueIdAlertQueryProperty, VenueNotificationList } from "../properties";
import { APIClient, APIClientBindings, APIClientReq } from "../../components";
import PromisePool from "@supercharge/promise-pool";
var excel = require("excel4node");
var path = require("path");
const fs = require("fs");

export class TelemetryNewVenueListController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(APIClientBindings.CLIENT_REQ) private apiClientReq: APIClientReq,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.venue-business-grid") private venueBusinessGrid: VenueBusinessGrid,
        @inject("services.venue-msp-grid") private venueMSPGrid: VenueMSPGrid,
        @inject("services.venue-shasta-grid") private venueShastaGrid: VenueShastaGrid,
        @inject("services.venue-flat-grid") private venueFlatGrid: VenueFlatGrid,
        @inject("services.graph-service") private graphService: GraphService,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    private validateFileName(fileName: string) {
        if (fileName.includes('..') || path.isAbsolute(fileName)) {
            throw new HttpErrors.BadRequest(`Invalid file name : ${fileName}`);
       }
        const resolved = path.resolve(process.cwd(), fileName);
        if (resolved.startsWith(process.cwd())) return resolved;
        throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
      }
    async createWorkSheetData(
        file: any,
        sheetName: string,
        headers: string[],
        data: any,
        style: any
      ) {
        var sheet = file.addWorksheet(sheetName);
    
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
          sheet
            .cell(1, index + 1)
            .string(header)
            .style(style)
            .style(boldStyle);
          if (header == "Description") {
            sheet.column(index + 1).setWidth(130);
          } else if (header == "Tasks" || header == "Pending Task") {
            sheet.column(index + 1).setWidth(60);
          } else if (header == "Operations") {
            sheet.column(index + 1).setWidth(40);
          } else if (header == "Infrastructure") {
            sheet.column(index + 1).setWidth(50);
          } else if (header == "Alarms") {
            sheet.column(index + 1).setWidth(60);
          } else if (header == "VenueAddress") {
            sheet.column(index + 1).setWidth(150);
          } else if (header == "Hierarchical" || header == "Speedtest") {
            sheet.column(index + 1).setWidth(80);
          } else if (header == "Venue" || header == "Venues") {
            sheet.column(index + 1).setWidth(60);
          } else if (header == "Radio 2G") {
            sheet.column(index + 1).setWidth(40);
          } else if (header == "Radio 5G") {
            sheet.column(index + 1).setWidth(40);
          } else if (header == "Radio 6G") {
            sheet.column(index + 1).setWidth(40);
          } else if (header == "Actual Timestamp"){
            sheet.column(index + 1).setWidth(60);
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
            if (typeof value === "string") {
              sheet.cell(rowIndex, columnIndex).string(value).style(style);
              if (data[i]["Column Name"] == "InfraType") {
                sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
              }
            } else if (typeof value === "number") {
              sheet.cell(rowIndex, columnIndex).number(value).style(style);
            }
          }
          rowIndex = rowIndex + 1;
        }
      } 

      async createLegendSheetForNotificationsList(
        file: any,
        columnArray: string[],
        style: any,
        
      ) {
        var columnInfoArr = ["Column Name", "Description"];
        var columnData = [] as any;
    
        for (let i = 0; i < columnArray?.length; i++) {
          var obj = {} as any;
          
          if (columnArray[i] == "Type") {
            obj["Column Name"] = "Type";
            obj["Description"] = "The type of the notification (Alarm, Notification, Ticket).";
          }
          if (columnArray[i] == "Id") {
            obj["Column Name"] = "Id";
            obj["Description"] = "The Id of the notification.";
          }
          if (columnArray[i] == "Affects") {
            obj["Column Name"] = "Affects";
            obj["Description"] = "It depicts which entity is affected";
          }
          if (columnArray[i] == "Affected Entity") {
            obj["Column Name"] = "Affected Entity";
            obj["Description"] = "The type of entity that is affected";
          }
          if (columnArray[i] == "Summary") {
            obj["Column Name"] = "Summary";
            obj["Description"] = "The summary of the notifications";
          }
          if (columnArray[i] == "Description") {
            obj["Column Name"] = "Description";
            obj["Description"] = "The description of the notifications";
          }
          if (columnArray[i] == "Venue") {
            obj["Column Name"] = "Venue";
            obj["Description"] = "The venue details related to the affected entity.";
          }
          if (columnArray[i] == "Created") {
            obj["Column Name"] = "Created";
            obj["Description"] = "The timestamp at which the notification is created.";
          }
          if (columnArray[i] == "Severity") {
            obj["Column Name"] = "Severity";
            obj["Description"] = "The severity of the notification (Minor, Major, Critical)";
          }
          columnData.push(obj);
        }
    
        await this.createWorkSheetData(
          file,
          `Column Info`,
          columnInfoArr,
          columnData,
          style
        );
      }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venues', {
        responses: {
            '200': {
                description: 'get venues for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Venue data for organization',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get venues data grid for organization",
        description: `Returns paginated, filterable data grid of venues with comprehensive operational details.

**Purpose:**
- Retrieve venues for a specified organization with customizable views (\`Network\`, \`Business\`, \`Deployment\`)
- Support filtering, sorting, searching, and hierarchical or flat response structures

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have permission to access the organization and its venues
- Validates \`lat\`/\`long\` coordinates when sorting by \`Distance\` (latitude: -90 to 90, longitude: -180 to 180)
- \`Distance\` ordering only available for \`Flat\` response type

**Path Parameters:**
- \`id\`: Organization ID (integer, minimum: 1)

**Query Parameters:**
- \`offset\`, \`limit\`: Pagination controls
- \`viewType\`: Data perspective - \`Network\` (infrastructure/alarms), \`Business\` (state-based), \`Deployment\` (task-focused)
- \`response\`: Structure type - \`Flat\` or \`Tree\` (hierarchical)
- \`filter\`: Preset filters (\`All\`, \`Issues\`, \`Offline\`, \`Design\`, \`Deployment\`, \`Live\`, \`Disabled\`, \`Pending Tasks\`, \`Completed\`, \`Critical\`, \`Major\`)
- \`orderBy\`, \`order\`: Sorting configuration (supports \`Name\`, \`Organization\`, \`State\`, \`Country\`, \`In-Service\`, \`Infrastructure\`, \`Alarms\`, \`Distance\`, \`UpTime\`, \`CreatedAt\`, \`MaxUptime\`, \`Firmware\`)
- \`search\`: Text search across venue names
- \`columns\`: Comma-separated column list for data inclusion
- \`country\`, \`state\`, \`operations\`, \`firmwareVersion\`, \`orgIds\`, \`venueIds\`: Filter criteria
- \`exportData\`: Set to \`true\` for export format
- \`rollupInfras\`: Control infrastructure count aggregation (default: true)
- \`getAlarms\`: Include alarm zone information (default: false)
- \`getSiteOnly\`: Return only site-type venues (default: false)
- \`stateSorting\`: Enable state-based primary sorting (default: false)
- \`excludeZone\`: Omit zone field from response (default: false)
- \`venueType\`: Filter by venue type (1 or 2)
- \`timezoneOffset\`: User timezone offset for date formatting

**Response:**
- Returns venue grid data matching the selected \`viewType\` and \`response\` structure
- Includes infrastructure counts, operational status, alarms, tasks, and hierarchical paths based on view configuration

**Behavior:**
- Permission-based venue filtering applies when user has limited venue access
- Builds hierarchical relationships for \`Tree\` responses
- Delegates to specialized grid services based on organization type (Shasta, MSP, Business)

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`400\`: Invalid latitude/longitude for distance sorting
- \`403\`: Insufficient permissions to access organization or venues
- \`500\`: Internal server error`
    })
    @tags("APIs")
    async getVenues(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network' },
        })
        viewType: string,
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
            description: 'List of columns with comma seperated [Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks, Alarms, Connectivity, UpTime, Billing Status, Prepaid Usage, Exclude Billing, CreatedAt, MaxUptime, PeakTemperature, RebootTrend, Notes, Clients Count]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Offline', 'Design', 'Deployment', 'Live', 'Disabled', 'Pending Tasks', 'Completed', 'Critical', 'Major'], default: 'All' },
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'State', 'Country', 'In-Service', 'Infrastructure', 'Alarms', 'Distance', 'UpTime', 'CreatedAt', 'MaxUptime', 'Firmware'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'response',
            in: 'query',
            description: 'Response Type',
            schema: { type: 'string', enum: ['Flat', 'Tree'], default: 'Flat' },
        })
        response: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(countryQueryProperty) country: string,
        @param(operationsQueryProperty) operations: string,
        @param(venuestateQueryProperty) state: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(exportQueryProperty) exportData: boolean,
        @param({
            name: 'orderVenues',
            in: 'query',
            description: 'venue ids must be comma seperated',
            schema: { type: 'string' }
        })
        orderVenues: string,
        @param({
            name: 'rollupInfras',
            in: 'query',
            description: 'set to false if the infra count for a venue need not be rolled up',
            schema: { type: 'boolean' }
        })
        rollupInfras: boolean,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set to true if zone has to be returned',
            schema: { type: 'boolean', default: false},
        })
        getAlarms: boolean,
        @param({
            name: 'getSiteOnly',
            in: 'query',
            description: 'Set to true if only site venues to be returned',
            schema: { type: 'boolean', default: false},
        })
        getSiteOnly: boolean,
        @param({
            name: 'lat',
            in: 'query',
            description: 'Latitude of Venue',
            schema: { type: 'string'},
        })
        lat: number,
        @param({
            name: 'long',
            in: 'query',
            description: 'Longitude of Venue',
            schema: { type: 'string'},
        })
        long: number,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 5000 }
        })
        venueIds: string,
        @param({
          name: 'venueType',
          in: 'query',
          description: 'Venue type',
          schema: { type: 'integer', enum: [1, 2] },
        })
        venueType: number,
        @param({
            name: 'stateSorting',
            in: 'query',
            description: 'Enable state sorting for venues. Primary sorting will be based on views, then on orderBy parameter',
            schema: { type: 'boolean', default: false },
        })
        stateSorting: boolean,
        @param({
            name: 'excludeZone',
            in: 'query',
            description: 'Set to true if zone field is not required in the response',
            schema: { type: 'boolean', default: false },
        })
        excludeZone: boolean,
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            exportData = exportData ?? false;
            filter = filter ? filter : 'All';
            viewType = viewType ? viewType : 'Network'
            orderBy = orderBy ? orderBy : 'venue_id';
            excludeZone = excludeZone != undefined ? excludeZone : false;

            /*  
               * Order by Distance is only available for Flat list
               * If orderBy = Distance is passed other than Flat list 
               * then set orderBy to default (venue_id)
            */
            if(response != 'Flat' && orderBy == 'Distance') orderBy = 'venue_id'

            // Validating lat and long
            if(orderBy == 'Distance') {
                if((lat === undefined && long === undefined) || !(lat >= -90 && lat <= 90) || !(long >= -180 && long <= 180)) {
                this.error(`Venue List: Lat, Long values are incorrect : Lat ${lat} | Long ${long}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.REQUIRED_PARAMETERS,
                    ErrorCode.REQUIRED_PARAMETERS,
                )                
                }
            }
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search;
            response = response ? response.trim() : 'Flat';
            columns = columns ? columns.trim() : '';
            operations = operations ? operations.trim() : operations;
            getAlarms = getAlarms ? getAlarms : false;
            getSiteOnly = getSiteOnly ? getSiteOnly : false;
            const orgFields = ['orgId', 'orgTypeId', 'children', 'parentPath']

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true }, fields: orgFields });
            if (!orgRes) {
                this.error(`getVenueListWithOrg: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            const validateOrg = await this.orgUtil.verifyParent(id);

            this.orgUtil.verifyVenueLevel({});

            var result = [] as any;
            let orgChildren = orgRes?.children || [];
            let orgTypeId = orgRes?.orgTypeId;

            const needHierarchy: boolean = (() => {
                if (filter != 'All' || (search && search != null) || country || operations || state || firmwareVersion) {
                    return true;
                }
                return false;
            })();

            const { filterCurrentOrg, allowedVenues, buildHierarchy }: any = (() => {
                if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != CONSTANT.LEVEL_TYPE.MSP.ID) {
                    let orglist = Util.toArray(orgIds);
                    if (orglist?.length && !orglist?.includes(id)) {
                        return { filterCurrentOrg: false, allowedVenues: [], buildHierarchy: false || needHierarchy }
                    }
                    var venueList = this.orgUtil.allowedVenues(id);
                    if (venueList.length == 0) {
                        return { filterCurrentOrg: true, allowedVenues: [], buildHierarchy: false || needHierarchy };
                    } else {
                        return { filterCurrentOrg: false, allowedVenues: venueList, buildHierarchy: true || needHierarchy };
                    }
                } else {
                    return { filterCurrentOrg: false, allowedVenues: [], buildHierarchy: false || needHierarchy }
                }
            })();

            const { orglist, proceed }: { orglist: number[], proceed: boolean } = (() => {
                let orglist = Util.toArray(orgIds);
                if (!orglist?.length && !filterCurrentOrg)
                    return { orglist, proceed: true };
                const org_set: Set<number> = new Set(orgChildren);
                if (orglist.length) {
                    if (!filterCurrentOrg) {
                        org_set.add(id);
                    }
                    orglist = Array.from(new Set(orglist.filter((it: number) => org_set.has(it))));
                    return { orglist, proceed: orglist?.length > 0 }
                } else {
                    orglist = Array.from(org_set);
                    return { orglist, proceed: orglist?.length > 0 }
                }
            })()

            if (!proceed) {
                return [];
            }

            const level = (orgRes?.parentPath?.length)! + 1 ;
            let parameters: any = {
                id, orgChildren, orgTypeId, columns, viewType, offset, limit, orderBy, order,
                timezoneOffset, filter, search, country, operations, state, firmwareVersion,
                orglist, filterCurrentOrg, allowedVenues, buildHierarchy, needHierarchy,
                exportData, orderVenues, rollupInfras, getAlarms, getSiteOnly, level, lat, long, venueIds,
                identityLevel: this.currentUser?.level, venueType, stateSorting: stateSorting ?? false, excludeZone
            };
            //
            if (response == 'Flat') {
                return await this.venueFlatGrid.getVenueFlatList(parameters);
            }

            if (orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                result = await this.venueShastaGrid.getVenuesForShastaOrg(parameters);
            } else if (orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                result = await this.venueMSPGrid.getVenuesForMSPOrg(parameters);
            } else if (orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID || orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                result = await this.venueBusinessGrid.getVenuesForBusinessOrg(parameters);
            }

            return result;
        } catch (error: any) {
            this.error(` getVenueListWithOrg: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venues/count', {
        responses: {
            '200': {
                description: 'get venues for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Venue data for organization',
                            type: 'object',
                            properties: {
                                all: { type: 'number' },
                                issues: { type: 'number' },
                                offline: { type: 'number' },
                                pending: { type: 'number' },
                                completed: { type: 'number' },
                                design: { type: 'number' },
                                deployment: { type: 'number' },
                                live: { type: 'number' },
                                disabled: { type: 'number' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get venue counts for organization",
        description: `Returns aggregated venue counts categorized by view type and filter criteria.

**Purpose:**
- Provide statistical breakdown of venues within an organization
- Support counts for different view types (\`Network\`, \`Business\`, \`Deployment\`) with corresponding metrics

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have permission to access the organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Organization ID (integer, minimum: 1)

**Query Parameters:**
- \`viewType\`: Determines count categories - \`Network\` (issues, offline), \`Business\` (design, deployment, live, disabled), \`Deployment\` (pending, completed)
- \`columns\`: Comma-separated column list affecting data inclusion
- \`search\`: Filter counts by venue name, infrastructure status, tasks, room, or notes
- \`country\`, \`state\`, \`operations\`, \`firmwareVersion\`, \`orgIds\`: Additional filter criteria
- \`getAlarms\`: Include alarm severity counts (\`Critical\`, \`Major\`) when \`true\`
- \`getSiteOnly\`: Count only site-type venues when \`true\`
- \`venueType\`: Filter by venue type (1 or 2)

**Response:**
- \`all\`: Total count of venues matching filters
- **Network view**: \`issues\` (with alarms), \`offline\` (all infrastructure disconnected)
- **Business view**: \`design\`, \`deployment\`, \`live\`, \`disabled\` (state-based counts)
- **Deployment view**: \`pending\` (with incomplete tasks), \`completed\` (all tasks done)
- **With \`getAlarms=true\`**: \`Critical\`, \`Major\` (alarm severity counts)

**Behavior:**
- Dynamically constructs SQL query based on \`viewType\` and filters
- Permission-based venue filtering for users with restricted access
- Retrieves firmware version data from external Firmware microservice when \`firmwareVersion\` filter applied

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getCounts(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network' },
        })
        viewType: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Operations, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by infra name, infra status, tasks, room, notes',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(venuestateQueryProperty) state: string,
        @param(operationsQueryProperty) operations: string,

        @param(countryQueryProperty) country: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set to true if zone has to be returned',
            schema: { type: 'boolean', default: false},
        })
        getAlarms: boolean,
        @param({
            name: 'getSiteOnly',
            in: 'query',
            description: 'Set to true if only site venues to be returned',
            schema: { type: 'boolean', default: false},
        })
        getSiteOnly: boolean,
        @param({
          name: 'venueType',
          in: 'query',
          description: 'Venue type',
          schema: { type: 'integer', enum: [1, 2] },
        })
        venueType: number,
    ): Promise<any | null> {
        try {

            search = search ? search.trim().toLowerCase() : search

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getVenueCount: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(id);

            this.orgUtil.verifyVenueLevel({});

            var allowedvenuesQuery = '';
            var orglistQuery = '';
            var infracountQuery = '';
            var infrajoinQuery = '';
            var searchQuery = '';
            var searchOrgQuery = '';
            var searchStateQuery = '';
            var countryfilterQuery = '';
            var orgIdsListQuery = '';
            var orgQuery = '';
            var orgjoinQuery = '';
            var operationsQuery = '';
            var operationsQuery1 = '';
            var operationsfilterQuery = '';
            var statefilterQuery = '';
            var versionfilterQuery = '';
            var venueTypefilterQuery = '';
            var networkQuery = '';
            var businessQuery = '';
            var businessSelectQuery = '';
            var downQuery = '';
            var alarmselectQuery = '';
            var alarmjoinQuery = '';
            var deploymentQuery = '';
            var deploymentSelectQuery = '';
            var getAlarmsQuery = '';
            var getAlarmSelectQuery = '';
            var venueTypeQuery = '';
            var venueOrgQuery = ''
            var allCountQuery = '';
            var alarmCTEQuery = '';
            var alarmGroupBy = '';


            if (viewType == 'Network') {

                alarmCTEQuery = ` alertdata as (select venue_id, alert_type, alert_impact,
                bool_or(alert_type = 'alarm') as alarm_status from alerts where alert_status = 'open' and alert_type = 'alarm'
				group by venue_id,alert_type,alert_impact),`

                alarmGroupBy = `,aler.alarm_status`;

                alarmjoinQuery = `left join alertdata aler
                on (aler.venue_id = venue.venue_id or aler.venue_id = ANY(venue.children))`

                alarmselectQuery = `bool_or(coalesce(aler.alarm_status, false)) as alarm,`

                downQuery = ` count(case when infra.real_infra = true then 1 end) :: integer as totalinfras,
                    count (case
                    when infra.status = 'disconnected' and infra.real_infra = true
                    then 1
                    end) :: integer as offlineinfras,
                    count (case
                    when infra.status = 'connected' and infra.real_infra = true
                    then 1
                    end) :: integer as onlineinfras,`

                networkQuery = `count(case when alarm is true then 1 end)::integer as issues,
                    count(case when totalinfras > 0 and onlineinfras = 0 and offlineinfras > 0 then 1 end):: integer as "offline",`

                infrajoinQuery = `left join
                    (select * from public."Infrastructure" where is_active = true) infra
                    on (infra.venue_id = venue.venue_id or infra.venue_id = ANY(venue.children))`

            } else if (viewType == 'Business') {

                businessQuery = `(case when state = 2 then true else false end) as design,
                    (case when state = 1 then true else false end) as deployment,
                    (case when state = 4 then true else false end) as live,
                    (case when state = 3 then true else false end) as disabled,`

                businessSelectQuery = `count(case when design is true then 1 end)::integer as "design", 
                    count(case when deployment is true then 1 end)::integer as "deployment",
                    count(case when live is true then 1 end)::integer as "live",
                    count(case when disabled is true then 1 end)::integer as "disabled",`

            } else if (viewType == 'Deployment') {
                deploymentQuery = `count(distinct infra.infra_item_id) filter(where (
                    installed = false or photos = false or initialized = false or validated = false)) :: integer as "pendingTasks",`

                deploymentSelectQuery = `count(case when ("pendingTasks")::int > 0 then 1 end)::integer as "pending",
                   count(case when ("pendingTasks")::int = 0 then 1 end)::integer as "completed",`

                infrajoinQuery = `left join
                    (select * from public."Infrastructure" where is_active = true) infra
                    on (infra.venue_id = venue.venue_id or infra.venue_id = ANY(venue.children))`
            }

            orgQuery = `and venue.org_id in (select org_id from org_list)`
            if (orgRes?.orgTypeId == 2) {
                orglistQuery = `org_list as (select org_id, display_name, org_type_id from "Organization" 
                    join (select unnest(children) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                    on(org_id = _org_id and is_active = true) ${orgIds ? `where org_id in(${Util.toArray(orgIds)?.join(',')})` : ''}),`

            } else {
                orglistQuery = `org_list as (select org_id, display_name, org_type_id from "Organization" 
                    join (select unnest(array_cat(children, array[org_id])) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                    on(org_id = _org_id and is_active = true) ${orgIds ? `where org_id in(${Util.toArray(orgIds)?.join(',')})` : ''}),`
            }

            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
                var venueList = this.orgUtil.allowedVenues(id);
                orglistQuery = `org_list as (select org_id, display_name, org_type_id from "Organization" 
                    join (select unnest(children) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                    on(org_id = _org_id and is_active = true) ${orgIds ? `where org_id in(${Util.toArray(orgIds)?.join(',')})` : ''}),`

                if (venueList.length == 0) {
                    orgQuery = `and (venue.org_id in (select org_id from org_list))`
                } else {
                    allowedvenuesQuery = `or venue.venue_id in (${venueList.join()})`
                    orgQuery = `and (venue.org_id in (select org_id from org_list) ${allowedvenuesQuery} )`
                }
            }

            var requiredCountry: any = Util.toArray(country, false)
            if (requiredCountry?.length) {
                countryfilterQuery = `and venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`
            }

            var orglist: any = Util.toArray(orgIds)
            if (orglist?.length) {
                orgIdsListQuery = `and venue.org_id in(${orglist.join(',')})`
            }

            const ALLOWED_VENUE_OPERATIONS = new Set(['alarm', 'ticket', 'firmware']);
            var requiredOperations: any = Util.toArray(operations, false)
            if (requiredOperations?.length) {
                alarmjoinQuery = ''
                alarmselectQuery = ''

                operationsQuery = `alt as (
                    select
                    alert_type,
                    venue_id,
                    affected_venues
                    from alerts where alert_status = 'open'),`

                operationsQuery1 = `(select COALESCE(bool_or(true),false) as ticket_status from alt where alert_type = 'ticket' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as ticket,
                    (select COALESCE(bool_or(true),false) as alarm_status from alt where alert_type = 'alarm' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as alarm,
                    (select COALESCE(bool_or(true),false) as firmware_status from alt where alert_type = 'notification' and (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as firmware,`

                const safeOperations = requiredOperations.filter((it: string) => ALLOWED_VENUE_OPERATIONS.has(it));
                if (safeOperations.length) {
                    operationsfilterQuery = `where (${safeOperations.map((it: string) => ` ${it} is true `).join(' or ')})`;
                }
            }

            var requiredState: any = Util.toArray(state, false)
            if (requiredState?.length) {
                statefilterQuery = requiredState.length ? ` and venue.state in(${requiredState.join()})` : ''
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = orgRes?.children;
                orgArray?.push(id);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                if (venuewithVersions?.length == 0) {
                    return []
                }
                if (venuewithVersions?.length != 0) {
                    versionfilterQuery = ` and venue.venue_id in(${venuewithVersions.join()})`
                }
            }

            if (search) {
                var checkNumber = /\d/;
                var hasNumber = checkNumber.test(search);
                if (search.includes('scheduleid') && hasNumber) {
                    search = search.trim();
                    var scheduleId: any;
                    if (search.includes('venues')) {
                        var schedule = search.split('venues:')[0]
                        scheduleId = schedule.match(/\d/g);
                    } else {
                        scheduleId = search.match(/\d/g);
                    }
                    scheduleId = scheduleId.join("");
                    const venueIds = search?.split('venues:')[1];
                    var venueArr: any = [];
                    if (venueIds != undefined) {
                        venueArr = venueIds.split(',').map(function (el) { return +el; });
                    }
                    if (venueArr?.length > 0) {
                        searchQuery = `and venue.venue_id in (${venueArr?.join()})`;
                        orgQuery = '';
                    } else {
                        var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?scheduleId=${scheduleId}`
                        let venueScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                        if (venueScheduledRes?.data?.length != 0) {
                            searchQuery = `and venue.venue_id in (${venueScheduledRes?.data?.join()})`;
                            orgQuery = '';
                        } else if (venueScheduledRes?.data?.length == 0) {
                            return []
                        }
                    }
                } else {
                    if (search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    // if (!columns || (columns && columns?.includes('Organization'))) {
                    //     orgjoinQuery = `left join 
                    //     (select display_name, org_id, org_type_id from public."Organization" where is_active = true) org
                    //     on org.org_id = venue.org_id`

                    //     searchOrgQuery = ` or org.display_name ilike '%${search}%'`
                    // }
                    // if ((!columns && viewType == 'Business') || (columns && columns?.includes('State'))) {
                    //     const searchState = this.searchByVenueState(search)
                    //     searchStateQuery = searchState.length ? ` or state in(${searchState.join()})` : ''
                    // }
                    // here
                    //searchQuery = `and ( name ilike '%${search}%' ${searchOrgQuery} ${searchStateQuery})`
                    searchQuery = `and ( name ilike '%${search}%' ${columns?.includes('Notes') ? `or venue_notes ilike '%${search}%'` : ''} ${searchOrgQuery} ${searchStateQuery})`
                }
            }

            allCountQuery = `count(distinct venue_id)::int as all`;

            if(getAlarms == true) {
                getAlarmsQuery = `bool_or(coalesce(aler.critical_alarm, false)) as criticalalarm,
				bool_or(coalesce(aler.major_alarm, false)) as majoralarm,`

                getAlarmSelectQuery = `count(case when criticalalarm is true then 1 end)::integer as "Critical",
				count(case when majoralarm is true then 1 end)::integer as "Major",`;

                if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) { 
                    venueOrgQuery = ` and venue.org_id != ${id}`;
                }

                alarmCTEQuery = ` alertdata as (select venue_id, alert_type, alert_impact,
                bool_or(alert_type = 'alarm' and alert_impact = 2) as critical_alarm,
				bool_or(alert_type = 'alarm' and alert_impact = 1) as major_alarm from alerts where alert_status = 'open' and alert_type = 'alarm'
				group by venue_id,alert_type,alert_impact),`

                alarmGroupBy = `,aler.critical_alarm, aler.major_alarm`;

                alarmjoinQuery = `left join alertdata aler
                on (aler.venue_id = venue.venue_id or aler.venue_id = ANY(venue.children))`

                allCountQuery = `count(distinct venue_id)::int as "All"`
            }

            if(getAlarms == true || getSiteOnly == true) {
                venueTypeQuery = ` and venue.venue_type = 1`;
            }
            if(venueType) {
              venueTypefilterQuery = ` and venue.venue_type = ${venueType}`;
            }

            var mainQuery = getAlarms == true ? `with
                ${orglistQuery}
                ${operationsQuery}
                ${alarmCTEQuery}
                venuedata as(
                select
                ${getAlarmsQuery}
                venue.venue_id
                from public."Venue" venue
                ${infrajoinQuery}
                ${alarmjoinQuery}
                ${orgjoinQuery}
                where venue.is_active = true ${venueTypeQuery} ${venueOrgQuery} ${orgQuery} ${orgIdsListQuery} ${countryfilterQuery} ${statefilterQuery} ${versionfilterQuery} ${searchQuery} ${venueTypefilterQuery}      
                group by venue.venue_id ${alarmGroupBy}
                order by venue.venue_id ASC
                )
                select
                ${getAlarmSelectQuery}
                ${allCountQuery}
                from venuedata
                ${operationsfilterQuery}
                `
                :
                `with
                ${orglistQuery}
                ${operationsQuery}
                ${alarmCTEQuery}
                venuedata as(
                select
                ${operationsQuery1} ${alarmselectQuery} ${downQuery} ${businessQuery} ${deploymentQuery} ${getAlarmsQuery}
                venue.venue_id
                from public."Venue" venue
                ${infrajoinQuery}
                ${alarmjoinQuery}
                ${orgjoinQuery}
                where venue.is_active = true ${venueTypeQuery} ${orgQuery} ${orgIdsListQuery} ${countryfilterQuery} ${statefilterQuery} ${versionfilterQuery} ${searchQuery} ${venueTypefilterQuery}      
                group by venue.venue_id ${alarmGroupBy}
                order by venue.venue_id ASC
                )
                select
                ${networkQuery}
                ${businessSelectQuery}
                ${deploymentSelectQuery}
                ${getAlarmSelectQuery}
                ${allCountQuery}
                from venuedata
                ${operationsfilterQuery}
                `

            //console.log(mainQuery);
            const res = await this.DataSource.execute(mainQuery);

            return res[0];

        } catch (error: any) {
            this.error(`Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/details', {
        responses: {
            '200': {
                description: 'get venue details',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueDetails',
                            description: 'Venue details',
                            type: 'object',
                            properties: {
                                venueName: {type: 'string'},
                                state: {type: 'number'},
                                venueType: {type: 'number'},
                                onlineInfras: {type: 'number'},
                                totalInfras: {type: 'number'},
                                pendingTasks: {type: 'number'},
                                totalTasks: {type: 'number'},
                                installPending: {type: 'number'},
                                photosPending: {type: 'number'},
                                initializePending: {type: 'number'},
                                validatePending: {type: 'number'},
                                infraTypeCount: {type: 'object'},
                                criticalAlarm: {type: 'number'},
                                majorAlarm: {type: 'number'},
                                minorAlarm: {type: 'number'},
                                zone: {type: 'string'},
                                awaitingTickets: {type: 'number'},
                                firmwareVersion: {type: 'string'},
                                scheduledAt: {type: 'string'},
                                uptimeReported: {type: 'number'},
                                realInfra: {type: 'boolean'},
                                venueNotes: {type: 'string'},
                            }
                        },
                    },
                }
            }
        },
        summary: "Get comprehensive venue details",
        description: `Returns detailed operational metrics and status information for a specific venue.

**Purpose:**
- Retrieve complete venue information including infrastructure summary, deployment tasks, alarms, and firmware status
- Aggregate data from venue's direct infrastructure and child venue infrastructure

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have permission to access the venue's parent organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Venue ID (integer, minimum: 1)

**Response:**
- \`venueName\`: Name of the venue
- \`state\`: Venue operational state (1: Deployment, 2: Design, 3: Disabled, 4: Live)
- \`venueType\`: Type classification of venue
- \`onlineInfras\`: Count of connected infrastructure devices
- \`totalInfras\`: Total infrastructure device count
- \`pendingTasks\`: Sum of incomplete deployment tasks (install, photos, initialize, validate)
- \`totalTasks\`: Total deployment tasks defined
- \`installPending\`, \`photosPending\`, \`initializePending\`, \`validatePending\`: Individual task category counts
- \`infraTypeCount\`: Object with infrastructure type distribution (e.g., \`{"AP": 5, "Switch": 2}\`)
- \`criticalAlarm\`, \`majorAlarm\`, \`minorAlarm\`: Active alarm counts by severity
- \`zone\`: Alarm zone classification (\`Red Zone\`, \`Orange Zone\`, \`Yellow Zone\`, \`Green Zone\`)
- \`awaitingTickets\`: Count of open support tickets (only for user level < 3)
- \`firmwareVersion\`: Current firmware version deployed
- \`prevVersion\`: Previous firmware version
- \`firmwareStatus\`: Upgrade status
- \`scheduleId\`, \`scheduleDate\`, \`scheduleSnoozed\`: Firmware upgrade schedule details
- \`venueTimezone\`, \`defaultSchedule\`: Timezone and schedule configuration
- \`upgradedAt\`: Timestamp of last firmware upgrade
- \`uptimeReported\`: Average uptime percentage for connected and enabled infrastructure
- \`realInfras\`: Boolean indicating presence of real (non-test) infrastructure
- \`venueNotes\`: Notes associated with the venue

**Behavior:**
- Aggregates infrastructure and alarm data from venue and its children
- Fetches ticket count from Support microservice (conditional on user level)
- Retrieves firmware details from Firmware microservice
- Uses single-flight pattern for external service calls to prevent duplicate requests

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions to access venue
- \`500\`: Internal server error or external service failure`
    })
    @tags("APIs")
    async getVenueDetails(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number
    ) {
        try {
            const checkExist: any = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true } });
            if (!checkExist) {
                this.error(`getVenueDetails: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(checkExist?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: checkExist?.orgId })

            var res = {} as any;

            var queryResult = await this.DataSource.execute(`with
            infras as ( select infra_item_id,venue_id,org_id,status,real_infra,infra_category,type,installed,photos,initialized,validated,uptime_reported,enabled
            from "Infrastructure" infra where is_active = true ),
            alert as (select id, venue_id, org_id, affected_venues, alert_type, alert_impact 
            from alerts where alert_status = 'open' ),
            venue_result as (select venue_type, state, name, venue_notes,
            count(distinct infra_item_id) filter(where status = 'connected')::integer as onlineinfras,
            count(distinct infra_item_id)::integer as totalinfras,
            (count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as pendingtasks,
            (count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as totaltasks,
            count(distinct infra_item_id) filter(where installed = false)::integer as installpending,
            count(distinct infra_item_id) filter(where photos = false)::integer as photospending,
            count(distinct infra_item_id) filter(where initialized = false)::integer as initializepending,
            count(distinct infra_item_id) filter(where validated = false)::integer as validatepending, 
            (select jsonb_object_agg(type, count) from ( select type, count(*)::integer as count from infras where (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children)) group by type) as infras_counts) as infratypecount,
            coalesce(round(avg(uptime_reported::numeric) filter (where status = 'connected' and enabled = true) ,0)::double precision,0) as uptimereported,
            bool_or(real_infra) as realinfras,
            count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 2)::integer as criticalalarm,
            count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 1)::integer as majoralarm,
            count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 0)::integer as minoralarm,
            case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone
            from "Venue" venue
            left join infras on
            (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))
            left join alert on
            (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))
            where venue.is_active = true and venue.venue_id = ${venueId}
			group by venue.venue_id
            )
            select 
            name as "venueName",
            state,
            venue_type as "venueType",
            onlineinfras as "onlineInfras",
            totalinfras as "totalInfras",
            pendingtasks as "pendingTasks",
            totalTasks as "totalTasks",
            installpending as "installPending",
            photospending as "photosPending",
            initializepending as "initializePending",
            validatepending as "validatePending",
            infratypecount as "infraTypeCount",
            uptimereported as "uptimeReported",
            realinfras as "realInfras",
            criticalalarm as "criticalAlarm",
            majoralarm as "majorAlarm",
            minoralarm as "minorAlarm",
            venue_notes as "venueNotes",
            zone from venue_result`)

            res = queryResult[0] ? queryResult[0] : {};

            let venueIds = [] as any;
            venueIds.push(venueId);

            let ticket = false;
            if (this.currentUser?.level! < 3 ) {
                ticket = true;
            }

            let [ticketRes, firmwareRes] = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url:`${process.env.SUPPORT_URL}/ticket/venue/count?venueId=${venueId}`}) : Promise.resolve({ data:{} }),
                this.apiClient.interMicroServiceCallWithSingleFlight({method:'GET', url:`${process.env.FIRMWARE_URL}/firmware/upgrade/details?venueId=${venueId}`}),
            ]);

            res['awaitingTickets'] = ticketRes?.data?.awaitingTickets ?? 0;
            res['prevVersion'] = firmwareRes?.data?.prevVersion || null;
            res['firmwareVersion'] = firmwareRes?.data?.firmwareVersion || null;
            res['firmwareStatus'] = firmwareRes?.data?.firmwareStatus || null;
            res['scheduleId'] = firmwareRes?.data?.scheduleId || null;
            res['scheduleDate'] = firmwareRes?.data?.scheduleDate || null;
            res['scheduleSnoozed'] = firmwareRes?.data?.scheduleSnoozed || null;
            res['venueTimezone'] = firmwareRes?.data?.venueTimezone || null;
            res['defaultSchedule'] = firmwareRes?.data?.defaultSchedule || null;
            res['upgradedAt'] = firmwareRes?.data?.upgradedAt || null;

            return res;
        } catch (error) {
            this.error(`getVenueDetails: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
    @get('/venues/{id}/alerts', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueNotificationList',
                            description: 'List of Notifications for Venue',
                            type: 'object',
                            properties: VenueNotificationList
                        },
                    },
                }
            }
        },
        summary: "Get alerts and notifications for venue",
        description: `Returns paginated list of alerts, alarms, and notifications for a venue with advanced filtering.

**Purpose:**
- Retrieve alerts affecting a venue, its child venues, or indirectly via \`affected_entities\`
- Support filtering by status, severity, alert type, and time ranges

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have permission to access the venue's organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Venue ID (integer)

**Query Parameters:**
- \`offset\`, \`limit\`: Pagination controls (default: offset=0, limit=10)
- \`status\`: Alert status - \`open\` (active) or \`acknowledge\` (historical)
- \`severity\`: Filter by severity - \`all\`, \`critical\`, \`major\`, \`minor\`
- \`orderBy\`: Sort field (\`created_at\`, \`updated_at\`, \`alert_id\`, etc.)
- \`order\`: Sort direction (\`ASC\`, \`DESC\`)
- \`search\`: Text search across alert details, venue names, display names, and affected entities
- \`alertType\`: Filter by alert type (\`alarm\`, \`notification\`, \`ticket\`)
- \`alertImpact\`: Filter by impact level (0: minor, 1: major, 2: critical)
- \`createdDate\`, \`updatedDate\`: Date range filters (comma-separated dates)
- \`timezoneOffset\`: User timezone offset for date calculations
- \`infraId\`: Filter alerts related to specific infrastructure devices (comma-separated)

**Response:**
- Array of alert objects with \`alert_type\`, \`alert_id\`, \`display_name\`, \`description\`, \`alert_impact\`, \`alert_status\`, \`created_at\`, \`updated_at\`, \`affected_entities\`, \`venue_name\`, \`hierarchical\` (venue path)
- For rogue AP alerts (\`venue_alr_9\`): Includes infrastructure names of reporting devices
- For disconnection alerts (\`alr_1\`) with \`status=open\`: Includes \`connected_to\` information showing upstream connections

**Behavior:**
- Queries \`alerts\` table for \`status=open\`, \`closed_alerts\` for \`status=acknowledge\`
- Includes alerts where venue is directly affected or listed in \`affected_entities\` JSON
- Fetches hierarchical organization paths for affected venues
- Enhances rogue AP alerts with infrastructure names from \`metadata_payload\`
- For active disconnection alerts, queries upstream connection topology via \`lldp\` data

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getVenueNotifications(
        @param.path.number('id', { description: 'VenueId' }) venueId: number,
        @param(notificationOrderByProperty) orderBy: string,
        @param(statusNotificationProperty) status: string,
        @param({
            name: 'severity',
            in: 'query',
            required: true,
            description: 'Severity',
            schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
        })
        severity: string,
        @param(alertTypeFilterNotificationProperty) alertType: string,
        @param(impactFilterNotificationProperty) alertImpact: string,
        @param(createdDate) createdDate: string,
        @param(updatedDate) updatedDate: string,
        @param(timezoneOffset) timezoneOffset: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(infraIdAlertQueryProperty) infraId: string
    ): Promise<any | null> {
        try {

            const checkExist: any = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true } });
            if (!checkExist) {
                this.error(`getVenueNotifications: venueId: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            let orgId = checkExist?.orgId;
            let venueChildren = checkExist?.children;
            await this.orgUtil.verifyParent(orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId });

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
            search = search ? search.trim().toLowerCase() : search

            let requiredInfras: Number[] = Util.toArray(infraId)

            if (orderBy == 'alert_id') {
                orderBy = `alert_type ${order}, alert_id ${order}`
                order = ``
            }

            let createDateQuery = ``
            let updateDateQuery = ``

            if (createdDate) {
                const requiredCreateDate = Util.toArray(createdDate, false)
                createDateQuery = await this.generateDate(requiredCreateDate, timezoneOffset, true)
            }

            if (updatedDate) {
                const requiredUpdateDate = Util.toArray(updatedDate, false)
                updateDateQuery = await this.generateDate(requiredUpdateDate, timezoneOffset, false)
            }

            // Alert Type Filter
            const requiredAlertType = Util.toArray(alertType, false)
            const selectedAlertTypeQuery: string = requiredAlertType.length ?
                ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''


            // Alert Impact Filter
            const requiredImpact = Util.toArray(alertImpact, true)
            const selectedImpact: string = requiredImpact.length ?
                ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''


            // Alert Impact Search Filter
            let impactSearchQuery = ``
            if (search) {
                const impact: any = {
                    low: 0,
                    medium: 1,
                    high: 2
                }

                const impactArray: any = []

                for (const key in impact) {
                    if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
                        impactArray.push(impact[key])
                    }
                }

                if (impactArray.length)
                    impactSearchQuery = `or (${impactArray.map((impact: any) => `alert_impact = ${impact}`).join(` or `)})`
            }

            search = search ? search.replace(/'/g, "''") : ''

            let infraIdQuery = infraId ? `and (infra_id in (${requiredInfras.join(',')}))` : ''

            // Search Box
            const searchQuery: string = search ? ` and (
            display_name ilike '%${search}%' or
            (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
            ${impactSearchQuery} or 
            "Venue".name ilike '%${search}%' or
            case when alert_type = 'notification' then (
            exists (
              select affected_entities from jsonb_array_elements(al.affected_entities) as ele
              where exists (
              select * from jsonb_array_elements(ele->'venues') as individual
              where individual->>'venue_name' ilike '%${search}%'
              )
            )) else (
            exists (
              select affected_entities from jsonb_array_elements(al.affected_entities) as ele
              where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
            )) end
            )` : ''

            //Gathering allowed venue list
            let allowedVenueListQuery = ''

            if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                permittedVenues = allowedVenues?.map((ele: any) => {
                    return ele.venueId
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and (al.venue_id in (${allowedVenueList}) or al.venue_id is null)`
                } else return []
            }

            //console.log('allowed venues query:', allowedVenueListQuery)

            var severityQuery = '';
            if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
            else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
            else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }

            let tableName = status == 'open' ? 'alerts' : 'closed_alerts'

            let notificationQuery =
                `select al.org_id, al.venue_id, "Venue".name as venue_name, alert_type, description, display_name, al.created_at as created_at, updated_at as updated_at, alert_status, alert_id, id, affected_entities, alert_impact, infra.is_active, alert_code, metadata_payload
            from ${tableName} al left join "Infrastructure" infra on infra.infra_item_id = al.infra_id left join "Venue" on ("Venue".venue_id = al.venue_id)
            where al.org_id = ${orgId} and (al.venue_id = ${venueId} ${venueChildren?.length > 0 ? `or al.venue_id in (${venueChildren?.join(',')})` : ''} 
            or exists (
            select 1 
            from jsonb_array_elements(affected_entities::jsonb) as org_entity
            left join lateral jsonb_array_elements(org_entity->'venues') as venue_entity on true
            where (venue_entity->>'venue_id')::integer = ${venueId}
            ${venueChildren?.length > 0 ? `or (venue_entity->>'venue_id')::integer in (${venueChildren?.join(',')})` : ''}
            )
            ) and alert_status = '${status}' ${severityQuery}
            ${infraIdQuery} ${allowedVenueListQuery} ${searchQuery} ${selectedAlertTypeQuery}
            ${selectedImpact} ${createDateQuery} ${updateDateQuery}
            order by ${orderBy} ${order}
            offset ${offset} limit ${limit}`

            //console.log(notificationQuery)
            var alertQueryResponse = await this.DataSource.execute(notificationQuery);

            alertQueryResponse = alertQueryResponse.map((item: any) => {
                if (item.alert_type == 'notification' && item.affected_entities?.length > 0) {
                    item.affected_entities[0].venues = item.affected_entities[0].venues?.filter((venue: any) =>
                        venue.venue_id == venueId || venueChildren.includes(venue.venue_id)
                    );
                }
                return item;
            });

            let venueArr = [] as any;
            alertQueryResponse.map((item: any) => {
                if (item.venue_id != null) {
                    venueArr.push(parseInt(item.venue_id));
                } else if (item.venue_id == null && item.affected_entities[0]?.venues?.length == 1) {
                    venueArr.push(parseInt(item.affected_entities[0]?.venues[0]?.venue_id));
                }
            })

            var getHierarchy = [] as any;

            if (venueArr?.length > 0) {
                venueArr = [...new Set(venueArr)];

                getHierarchy = await this.DataSource.execute(`select venue.venue_id,
                json_agg(json_build_object('venue_id', v.venue_id, 'venue_name', v.name)) as venue_hierarchy
                from "Venue" venue
                join "Venue" v on v.venue_id = any (
                string_to_array(
                replace(replace(venue.parent_path::text, '{', ''), '}', ''), ','
                )::int[]
                )
                where venue.is_active = true and venue.venue_id in (${venueArr.join(',')})
                group by venue.venue_id;
                `)
            }

            if (getHierarchy?.length > 0) {
                alertQueryResponse = alertQueryResponse.map((item: any) => {
                    const venue_hierarchy = getHierarchy.find((hierarchy: any) =>
                        (item.venue_id != null && parseInt(item.venue_id) == hierarchy.venue_id) ||
                        (item.venue_id == null &&
                            item.affected_entities[0]?.venues?.length == 1 &&
                            parseInt(item.affected_entities[0]?.venues[0]?.venue_id) == hierarchy.venue_id)
                    )?.venue_hierarchy || null;

                    return { ...item, venue_hierarchy };
                });

            }

            //adding infra name for rogue ap event
            const rogueInfras = [...new Set(
                alertQueryResponse
                    .filter((item: any) => item?.alert_code === 'venue_alr_9')
                    .flatMap((item: any) =>
                        item.metadata_payload["reported_by"]
                            ?.flatMap((infra: any) => {
                                const ids = [];
                                if (infra?.infra_id != undefined) {
                                    ids.push(infra.infra_id);
                                }
                                if (item?.metadata_payload?.category == 2 && infra?.offline_infra_id != undefined) {
                                    ids.push(infra.offline_infra_id);
                                }
                                return ids;
                            }) || []
                    )
            )];


            let infraNames = [];
            if (rogueInfras.length > 0) {
                infraNames = await this.DataSource.execute(`select infra_item_id, infra_display_name from "Infrastructure" where infra_item_id in (${rogueInfras.map((id: any) => `'${id}'`).join(',')})`);
            }

            const infraNameMap = new Map(infraNames.map((infra: any) => [infra.infra_item_id, infra.infra_display_name]));

            alertQueryResponse.forEach((item: any) => {
                if (item?.alert_code === 'venue_alr_9') {
                    item.metadata_payload["reported_by"]?.forEach((infra: any) => {
                        if (infraNameMap.has(infra.infra_id)) {
                            infra.infra_name = infraNameMap.get(infra.infra_id);
                        }
                        if (infraNameMap.has(infra.offline_infra_id)) {
                            infra.offline_infra_name = infraNameMap.get(infra.offline_infra_id);
                        }
                    });
                }
            });

            // Add connected_to information for active alerts with alert_code = 'alr_1'
            const alr1Alerts = alertQueryResponse.filter((alert: any) => 
                alert.alert_code === 'alr_1' && alert.alert_status === 'open' && 
                alert.affected_entities?.[0]?.infra_id
            );

            if (alr1Alerts.length > 0) {
                try {
                    this.info(`getVenueNotifications: Found ${alr1Alerts.length} alr_1 alerts, fetching connected_to info for venue: ${venueId}`);
                    
                    // Get unique infrastructure IDs from alr_1 alerts
                    const infraIds = [...new Set(alr1Alerts.map((alert: any) => alert.affected_entities?.[0]?.infra_id))];
                    
                    // Get infrastructure details for connected_to lookup (only for APs)
                    const infraDetails = await this.infrastructureRepository.find({
                        where: { 
                            infraItemId: { inq: infraIds }, 
                            isActive: true
                        },
                        fields: ['infraItemId', 'macAddress', 'infraCategory']
                    });

                    console.log('Infra details for connected_to lookup:', infraDetails);

                    if (infraDetails && infraDetails.length > 0) {
                        // Use GraphService to get connected_to information
                        const connectedToData = await this.graphService.getConnectedToForInfras(
                            infraDetails.map(infra => ({
                                infraItemId: infra.infraItemId!,
                                macAddress: infra.macAddress!,
                                infraCategory: infra.infraCategory!
                            }))
                        );

                        // Add connected_to information to alr_1 alerts
                        if (connectedToData && Object.keys(connectedToData).length > 0) {
                            this.info(`getVenueNotifications: Adding connected_to info to alr_1 alerts for venue: ${venueId}`);
                            alertQueryResponse = alertQueryResponse.map((item: any) => {
                                if (item.alert_code === 'alr_1' && item.alert_status === 'open' && 
                                    item.affected_entities?.[0]?.infra_id &&
                                    connectedToData[item.affected_entities[0].infra_id]) {
                                    return {
                                        ...item,
                                        connected_to: connectedToData[item.affected_entities[0].infra_id].connectedTo
                                    };
                                }
                                return item;
                            });
                        } else {
                            this.info(`getVenueNotifications: No connected_to data found for venue: ${venueId}`);
                        }
                    } else {
                        this.info(`getVenueNotifications: No AP infrastructure found for alr_1 alerts in venue: ${venueId}`);
                    }
                } catch (connectedToError) {
                    this.error(`getVenueNotifications: Error fetching connected_to info for venue: ${venueId}`, connectedToError);
                }
            }

          return { response: alertQueryResponse };

        } catch (e) {
            this.error(`getVenueNotifications: venueId: ${venueId} Error: `,e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true } })
    @get('/infra/{id}/alerts', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraNotificationList',
                            description: 'List of Notifications for Infra',
                            type: 'object',
                            properties: VenueNotificationList
                        },
                    },
                }
            }
        },
        summary: "Get alerts for infrastructure device",
        description: `Returns paginated list of alerts, alarms, and notifications for a specific infrastructure device.

**Purpose:**
- Retrieve alerts directly affecting an infrastructure device or indirectly via \`affected_entities\` JSON
- Support advanced filtering by status, severity, alert type, and time ranges

**Key Validations:**
- Infrastructure device with specified \`id\` must exist and be active
- User must have permission to access the device's organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`offset\`, \`limit\`: Pagination controls (default: offset=0, limit=10)
- \`status\`: Alert status - \`open\` (active) or \`acknowledge\` (historical)
- \`severity\`: Filter by severity - \`all\`, \`critical\`, \`major\`, \`minor\`
- \`orderBy\`: Sort field (\`created_at\`, \`updated_at\`, \`alert_id\`, etc.)
- \`order\`: Sort direction (\`ASC\`, \`DESC\`)
- \`search\`: Text search across alert details, infrastructure name, venue names, and affected entities
- \`alertType\`: Filter by alert type (\`alarm\`, \`notification\`, \`ticket\`)
- \`alertImpact\`: Filter by impact level (0: minor, 1: major, 2: critical)
- \`createdDate\`, \`updatedDate\`: Date range filters (comma-separated dates)
- \`timezoneOffset\`: User timezone offset for date calculations
- \`venueIds\`: Filter alerts related to specific venues (comma-separated)

**Response:**
- Array of alert objects with \`alert_type\`, \`alert_id\`, \`display_name\`, \`description\`, \`alert_impact\`, \`alert_status\`, \`created_at\`, \`updated_at\`, \`affected_entities\`, \`infra_name\`, \`venue_name\`, \`hierarchical\` (venue path)
- For disconnection alerts (\`alr_1\`) with \`status=open\`: Includes \`connected_to\` information showing upstream connection topology

**Behavior:**
- Queries \`alerts\` table for \`status=open\`, \`closed_alerts\` for \`status=acknowledge\`
- For \`status=open\`: Only returns alerts where infrastructure is enabled (\`enabled=true\`)
- Includes alerts where infrastructure is directly affected (\`infra_id\` match) or nested in \`affected_entities\` JSON
- Fetches hierarchical organization paths for affected venues
- For active disconnection alerts, queries upstream connection topology via \`lldp\` data to populate \`connected_to\` field

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getInfraNotifications(
        @param.path.number('id', { description: 'InfraId' }) infraId: number,
        @param(notificationOrderByProperty) orderBy: string,
        @param(statusNotificationProperty) status: string,
        @param({
            name: 'severity',
            in: 'query',
            required: true,
            description: 'Severity',
            schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
        })
        severity: string,
        @param(alertTypeFilterNotificationProperty) alertType: string,
        @param(impactFilterNotificationProperty) alertImpact: string,
        @param(createdDate) createdDate: string,
        @param(updatedDate) updatedDate: string,
        @param(timezoneOffset) timezoneOffset: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(venueIdAlertQueryProperty) venueIds: string
    ): Promise<any | null> {
        try {

            const checkExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infraId, isActive: true } });
            if (!checkExist) {
                this.error(`getInfraNotifications: infraId: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let orgId = checkExist?.orgId;
            await this.orgUtil.verifyParent(orgId);
            this.orgUtil.verifyVenueLevel({ sessionId: orgId });

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
            search = search ? search.trim().toLowerCase() : search

            if (orderBy == 'alert_id') {
                orderBy = `alert_type ${order}, alert_id ${order}`
                order = ``
            }

            let createDateQuery = ``
            let updateDateQuery = ``

            if (createdDate) {
                const requiredCreateDate = Util.toArray(createdDate, false)
                createDateQuery = await this.generateDate(requiredCreateDate, timezoneOffset, true)
            }

            if (updatedDate) {
                const requiredUpdateDate = Util.toArray(updatedDate, false)
                updateDateQuery = await this.generateDate(requiredUpdateDate, timezoneOffset, false)
            }

            // Alert Type Filter
            const requiredAlertType = Util.toArray(alertType, false)
            const selectedAlertTypeQuery: string = requiredAlertType.length ?
                ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''


            // Alert Impact Filter
            const requiredImpact = Util.toArray(alertImpact, true)
            const selectedImpact: string = requiredImpact.length ?
                ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''

            let requiredVenues: Number[] = Util.toArray(venueIds)
            let venueIdQuery = requiredVenues?.length ? `and (al.venue_id in (${requiredVenues.join(',')}) or array[${requiredVenues.join(',')}] && al.affected_venues)` : ''
  
            // Alert Impact Search Filter
            let impactSearchQuery = ``
            if (search) {
                const impact: any = {
                    low: 0,
                    medium: 1,
                    high: 2
                }

                const impactArray: any = []

                for (const key in impact) {
                    if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
                        impactArray.push(impact[key])
                    }
                }

                if (impactArray.length)
                    impactSearchQuery = `or (${impactArray.map((impact: any) => `alert_impact = ${impact}`).join(` or `)})`
            }

            search = search ? search.replace(/'/g, "''") : ''

            // Search Box
            const searchQuery: string = search ? ` and (
            display_name ilike '%${search}%' or
            (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
            ${impactSearchQuery} or 
            "Venue".name ilike '%${search}%' or 
            infra.infra_display_name ilike '%${search}%' or
            case when alert_type = 'notification' then (
            exists (
              select affected_entities from jsonb_array_elements(al.affected_entities) as ele
              where exists (
              select * from jsonb_array_elements(ele->'venues') as individual
              where individual->>'venue_name' ilike '%${search}%'
              )
            )) else (
            exists (
              select affected_entities from jsonb_array_elements(al.affected_entities) as ele
              where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
            )) end
            )` : ''

            //Gathering allowed venue list
            // let allowedVenueListQuery = ''

            // if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false) {
            //     let allowedVenues = this.currentUser.venues
            //     let permittedVenues: any = []
            //     permittedVenues = allowedVenues?.map((ele: any) => {
            //         return ele.venueId
            //     })
            //     console.log('permittedVenues:', permittedVenues)
            //     if (permittedVenues.length) {
            //         let allowedVenueList = permittedVenues.join(',')
            //         allowedVenueListQuery = `and (al.venue_id in (${allowedVenueList}) or al.venue_id is null)`
            //     } else return []
            // }

            // console.log('allowed venues query:', allowedVenueListQuery)

            var severityQuery = '';
            if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
            else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
            else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }

            let tableName = status == 'open' ? 'alerts' : 'closed_alerts'

            let notificationQuery =
                `select al.org_id, al.infra_id, infra.infra_display_name as infra_name, al.venue_id, "Venue".name as venue_name, alert_type, description, display_name, al.created_at as created_at, updated_at as updated_at, alert_status, alert_id, id, affected_entities, alert_impact, infra.is_active, alert_code, metadata_payload
            from ${tableName} al left join "Infrastructure" infra on infra.infra_item_id = ${infraId} left join "Venue" on ("Venue".venue_id = al.venue_id)
            where al.org_id = ${orgId} and (al.infra_id = ${infraId} or exists (
            select 1 
            from jsonb_array_elements(affected_entities::jsonb) as org_entity
            left join lateral jsonb_array_elements(org_entity->'venues') as venue_entity on true
            left join lateral jsonb_array_elements(venue_entity->'infrastructure') as infra_entity on true
            where (infra_entity->>'infra_id')::integer = ${infraId}
            )) and alert_status = '${status}' ${status == 'open' ? ' and infra.enabled = true' : ''} ${severityQuery}
            ${venueIdQuery} ${searchQuery} ${selectedAlertTypeQuery}
            ${selectedImpact} ${createDateQuery} ${updateDateQuery}
            order by ${orderBy} ${order}
            offset ${offset} limit ${limit}`

            // console.log(notificationQuery)
            var alertQueryResponse = await this.DataSource.execute(notificationQuery);

            let venueArr = [] as any;
            alertQueryResponse.map((item: any) => {
                if (item.venue_id != null) {
                    venueArr.push(parseInt(item.venue_id));
                } else if (item.venue_id == null && item.affected_entities[0]?.venues?.length == 1) {
                    venueArr.push(parseInt(item.affected_entities[0]?.venues[0]?.venue_id));
                }
            })

            var getHierarchy = [] as any;

            if (venueArr?.length > 0) {
                venueArr = [...new Set(venueArr)];

                getHierarchy = await this.DataSource.execute(`select venue.venue_id,
                json_agg(json_build_object('venue_id', v.venue_id, 'venue_name', v.name)) as venue_hierarchy
                from "Venue" venue
                join "Venue" v on v.venue_id = any (
                string_to_array(
                replace(replace(venue.parent_path::text, '{', ''), '}', ''), ','
                )::int[]
                )
                where venue.is_active = true and venue.venue_id in (${venueArr.join(',')})
                group by venue.venue_id;
                `)
            }

            if (getHierarchy?.length > 0) {
               
                alertQueryResponse = alertQueryResponse.map((item: any) => {
                    const venue_hierarchy = getHierarchy.find((hierarchy: any) =>
                        (item.venue_id != null && parseInt(item.venue_id) == hierarchy.venue_id) ||
                        (item.venue_id == null &&
                            item.affected_entities[0]?.venues?.length == 1 &&
                            parseInt(item.affected_entities[0]?.venues[0]?.venue_id) == hierarchy.venue_id)
                    )?.venue_hierarchy || null;

                    return { ...item, venue_hierarchy };
                });

            }

            // Add connected_to information for active alerts with alert_code = 'alr_1'
            const alr1Alerts = alertQueryResponse.filter((alert: any) => 
                alert.alert_code === 'alr_1' && alert.alert_status === 'open' &&
                alert.affected_entities?.[0]?.infra_id
            );

            if (alr1Alerts.length > 0) {
                try {
                    this.info(`getInfraNotifications: Found ${alr1Alerts.length} alr_1 alerts, fetching connected_to info for infraId: ${infraId}`);
                    
                    // Get infrastructure details for connected_to lookup
                    const infraDetails = await this.infrastructureRepository.findOne({
                        where: { infraItemId: infraId, isActive: true },
                        fields: ['infraItemId', 'macAddress', 'infraCategory']
                    });

                    if (infraDetails && infraDetails.infraItemId && infraDetails.macAddress && infraDetails.infraCategory) {
                        // Use GraphService to get connected_to information
                        const connectedToData = await this.graphService.getConnectedToForInfras([{
                            infraItemId: infraDetails.infraItemId,
                            macAddress: infraDetails.macAddress,
                            infraCategory: infraDetails.infraCategory
                        }]);

                        // Add connected_to information to alr_1 alerts
                        if (connectedToData && connectedToData[infraId]) {
                            this.info(`getInfraNotifications: Adding connected_to info to alr_1 alerts for infraId: ${infraId}`);
                            alertQueryResponse = alertQueryResponse.map((item: any) => {
                                if (item.alert_code === 'alr_1' && item.alert_status === 'open') {
                                    return {
                                        ...item,
                                        connected_to: connectedToData[infraId].connectedTo
                                    };
                                }
                                return item;
                            });
                        } else {
                            this.info(`getInfraNotifications: No connected_to data found for infraId: ${infraId}`);
                        }
                    } else {
                        this.warn(`getInfraNotifications: Infrastructure details incomplete for infraId: ${infraId}`);
                    }
                } catch (connectedToError) {
                    this.error(`getInfraNotifications: Error fetching connected_to info for infraId: ${infraId}`, connectedToError);
                }
            }

            return { response: alertQueryResponse };

        } catch (e) {
            this.error(`getInfraNotifications: infraId: ${infraId} Error: `,e)
            Util.throwInternalError(e)
        }
    }

    async generateDate(dates: string[], offset: number, flag: boolean) {
        let query = 'and (';
        const dateArr: string[] = [];

        if (flag) {
            for (let i in dates) {
                const { startDate, endDate } = Util.notificationDate(dates[i], offset);
                const text = `(created_at >= '${startDate}' and created_at <= '${endDate}')`;
                dateArr.push(text);
            }
        }

        else {
            for (let i in dates) {
                const { startDate, endDate } = Util.notificationDate(dates[i], offset);
                const text = `(updated_at >= '${startDate}' and updated_at <= '${endDate}')`;
                dateArr.push(text);
            }
        }

        query = query.concat(dateArr.join(' or '));
        query = query.concat(')');

        return query;
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW], checkForVenue: true },
      })
      @get("venues/{id}/alerts/export", {
          responses: {
              '200': {
                  description: 'Excel file download',
                  content: {
                      'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet': {
                          schema: {
                              type: 'string',
                              format: 'binary'
                          }
                      }
                  }
              }
          },
          summary: "Export venue alerts to Excel file",
          description: `Generates and downloads an Excel workbook containing venue alerts with customizable columns.

**Purpose:**
- Export up to 5,000 alerts for a venue to Excel format (\`.xlsx\`)
- Support same filtering options as alert list endpoint
- Include separate sheet with column legend/descriptions

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have \`ORG.VIEW\` permission

**Path Parameters:**
- \`id\`: Venue ID (integer)

**Query Parameters:**
- \`columns\`: Comma-separated list of columns to include (\`Type\`, \`Id\`, \`Affects\`, \`Summary\`, \`Venue\`, \`Created\`, \`Severity\`)
- \`status\`: Alert status - \`open\` (Actionable) or \`acknowledge\` (Historical) - determines sheet name and data source
- \`severity\`: Filter by severity (\`all\`, \`critical\`, \`major\`, \`minor\`)
- \`orderBy\`, \`order\`: Sorting configuration
- \`search\`: Text search filter
- \`alertType\`: Filter by type (\`alarm\`, \`notification\`, \`ticket\`)
- \`alertImpact\`: Filter by impact level
- \`createdDate\`, \`updatedDate\`: Date range filters
- \`timezoneOffset\`: For date formatting
- \`infraId\`: Filter by infrastructure devices

**Response:**
- Excel file with name format: \`Notifications-List-{Actionable|Historical}-{venueId}.xlsx\`
- Contains two sheets:
  1. Alert data sheet (\`Actionable\` or \`Historical\`)
  2. \`Column Info\` sheet with field descriptions

**Behavior:**
- Internally calls \`/venues/{id}/alerts\` endpoint with \`limit=5000\`, \`offset=0\`
- Auto-adds \`Id\` column and expands \`Affects\` to include \`Affected Entity\`, \`Summary\` to include \`Description\`
- Applies column ordering per \`defaultColumnsOrder\`
- Uses validated file path to prevent directory traversal attacks
- Streams file response and deletes from filesystem after send

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Insufficient permissions
- \`500\`: Export generation failure or file system error`
      })
      @tags("APIs")
      @oas.response.file()
      async exportNotificationsListCsv(
        @param.path.number('id', { description: 'VenueId' }) venueId: number,
        @param(alertsColumnProperty) columns: string,
        @param(notificationOrderByProperty) orderBy: string,
        @param(statusNotificationProperty) status: string,
        @param({
            name: 'severity',
            in: 'query',
            required: true,
            description: 'Severity',
            schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
        })
        severity: string,
        @param(alertTypeFilterNotificationProperty) alertType: string,
        @param(impactFilterNotificationProperty) alertImpact: string,
        @param(createdDate) createdDate: string,
        @param(updatedDate) updatedDate: string,
        @param(timezoneOffset) timezoneOffset: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(infraIdAlertQueryProperty) infraId: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
      ): Promise<any | null> {
        try {
    
          let limit = 5000
          let offset = 0
          status = status ? status : 'open'
    
          var file = new excel.Workbook();
          const style = file.createStyle({
            alignment: {
              vertical: "top",
              horizontal: "left",
            },
          });

          const defaultColumnsOrder = [
            "Type",
            "Id",
            "Affects",
            "Summary",
            "Venue",
            "Created",
            "Severity"
          ];


          var colArr = Util.toArray(columns, false)
          colArr.push("Id")
          if(colArr?.includes('Affects')) colArr.push('Affected Entity')
          if(colArr?.includes('Summary')) colArr.push('Description')

          let columnArray = defaultColumnsOrder
            .filter((column: string) => colArr.includes(column.trim()))
        
          // let columnArray = colArr
          //   .filter((column: string) => colArr.includes(column.trim()))
    
          const queryParams = `?offset=${offset}&limit=${limit}${
            search ? `&search=${search}` : ""}${
            order ?  `&order=${order}` : ""}${
            orderBy ? `&orderBy=${orderBy}` : ""}${
            status ? `&status=${status}` : `&status=open`}${
            severity ? `&severity=${severity}` : `&severity=all`}${
            alertType ? `&alertType=${alertType}` : ""}${
            venueId ? `&venueId=${venueId}` : ""}${
            infraId ? `&infraId=${infraId}` : ""}${
            alertImpact ? `&alertImpact=${alertImpact}` : ""}&getCount=true`
    
          const notificationsURL =
          `http://localhost:${process.env.PORT}/api/v1/venues/${venueId}/alerts` + queryParams
    
          const fileName = `Notifications-List-${status == 'open' ? 'Actionable' : 'Historical'}-${venueId}.xlsx`
          const sheetName = `${status == 'open' ? 'Actionable' : 'Historical'}`
          var data = [] as any
    
          let notificationsRes: any = await this.apiClientReq.interMicroServiceCallUsingReq({method: "GET", url: notificationsURL,requestTimeoutMS: 20 * 1000});
          let dbRes = notificationsRes?.data?.response || []
    
          if (dbRes?.length > 0) {
            const {} = await PromisePool.withConcurrency(dbRes?.length)
              .for(dbRes)
              .process(async (element: any) => {
                var obj = {} as any;
    
                let alertImpact = element.alert_impact
                let alertType: string = element.alert_type
                let affectedEntities = element?.affected_entities
                alertType = alertType[0].toUpperCase() + alertType.slice(1)            
                let alertId: string = element.alert_id
                let id = alertType + ' ' + alertId 
      
                obj["Id"] = id
    
                if (columnArray?.includes("Type")) {
                  obj["Type"] = alertType ?? "";
                }
    
                // if (columnArray?.includes("Summary")) {
                //   obj["Summary"] = element?.display_name ?? "";
                // }
    
                let venueNameArr:string[] = []
      
                if(columnArray?.includes("Venue") && ((element?.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) || element?.alert_type == 'ticket')) {
                  let venueName = element?.venue_name ?? ""
                  let venueId = element?.venue_id ?? ""
                  if(!venueId) 
                    venueNameArr.push('-')
                  else 
                    venueNameArr.push(`${venueName}`)
                }
                else if((element.alert_type == 'alarm' && element.alert_code.startsWith('ven')) || element.alert_type == 'notification') {
                  affectedEntities?.map((element:any) => {
                    element?.venues?.map((ele:any) => {
                      let venueId = ele?.venue_id
                      let venueName = ele?.venue_name
                      if(!venueId) 
                        venueNameArr.push('-')
                      else 
                        venueNameArr.push(`${venueName}`)
                    })
                  })
                }
    
                let venueName = venueNameArr.join(', ')
    
                if (columnArray?.includes("Venue")) {
                  obj["Venue"] = venueName ?? "";
                }
    
                let infraName = element?.affected_entities[0]?.infra_name
                let infraId = element?.affected_entities[0]?.infra_id
                let infraCategory = element?.affected_entities[0]?.infra_category == 'ap' ? 'AP' : element?.affected_entities[0]?.infra_category == 'switch' ? 'Switch' : ''
                let alertCode = element?.alert_code
                let metaData = element?.metadata_payload
    
                if (columnArray?.includes("Affects")) {
                  if(element.alert_type == 'notification') {
                    obj["Affects"] = venueName
                    obj["Affected Entity"] = 'Venue'
                  } 
    
    
                  else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) {
                    obj["Affects"] = `${infraName} (${infraId})`
                    obj["Affected Entity"] = infraCategory
                  }
    
                  else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('ven')) {
                    obj["Affects"] = venueName
                    obj["Affected Entity"] = 'Venue'
                  }
    
                  else if(element.alert_type == 'ticket') {
                    if(affectedEntities[0]?.hasOwnProperty('org_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.org_name} (${affectedEntities[0]?.org_id})`
                      obj["Affected Entity"] = 'Organization'
                    }
                    else if(affectedEntities[0]?.hasOwnProperty('venue_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.venue_name} (${affectedEntities[0]?.venue_id})`
                      obj["Affected Entity"] = 'Venue'
                    }
                    else if(affectedEntities[0]?.hasOwnProperty('infra_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.infra_name} (${affectedEntities[0]?.infra_id})`
                      obj["Affected Entity"] = 'Infrastructure'
                    }
                  }
    
                }
    
                if (columnArray?.includes("Summary")) {
                  obj["Summary"] = element?.display_name ?? "";
                }
                if (columnArray?.includes("Created")) {
                  obj["Created"] = element.created_at ?? "";
                }
                if (columnArray?.includes("Severity")) {
                  let severity = alertImpact == 0 ? 'Minor' : alertImpact == 1 ? 'Major' : alertImpact == 2 ? 'Critical' : ''
                  obj["Severity"] = severity
                }            
                data.push(obj);
              });
          }
    
          await this.createWorkSheetData(file, sheetName, columnArray, data, style)
          await this.createLegendSheetForNotificationsList(file, columnArray, style)
          file.write(fileName, (err: any, done: any) => {
            if (err) {
              this.error(
                `exportVenueNotificationCsv: venueID: ${venueId} ${
                  err.statusCode || err.status || 500
                } Error: ${JSON.stringify(err)}`
              )
            } else {
              const file = this.validateFileName(fileName)
    
              res.contentType(
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
              )
              res.setHeader(
                "Content-disposition",
                "attachment;filename=" + fileName
              )
              res.setHeader("Access-Control-Expose-Headers", "Content-Disposition")
              res.download(file, fileName)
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
              )
            }
          })
    
          return res
        }
        catch (e) {
          this.error(`exportNotificationsListCsv: Error: ${Util.stringifyError(error)}`)
          Util.throwInternalError(error)
        }
      }


      @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW], checkForVenue: true },
      })
      @get("infra/{id}/alerts/export", {
          responses: {
              '200': {
                  description: 'Excel file download',
                  content: {
                      'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet': {
                          schema: {
                              type: 'string',
                              format: 'binary'
                          }
                      }
                  }
              }
          },
          summary: "Export infrastructure alerts to Excel",
          description: `Generates and downloads an Excel workbook containing infrastructure device alerts.

**Purpose:**
- Export up to 5,000 alerts for an infrastructure device to Excel format (\`.xlsx\`)
- Support same filtering options as infrastructure alert list endpoint
- Include separate sheet with column legend/descriptions

**Key Validations:**
- Infrastructure device with specified \`id\` must exist and be active
- User must have \`ORG.VIEW\` permission

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`columns\`: Comma-separated list of columns to include (\`Type\`, \`Id\`, \`Affects\`, \`Summary\`, \`Venue\`, \`Created\`, \`Severity\`)
- \`status\`: Alert status - \`open\` (Actionable) or \`acknowledge\` (Historical) - determines sheet name
- \`severity\`: Filter by severity (\`all\`, \`critical\`, \`major\`, \`minor\`)
- \`orderBy\`, \`order\`: Sorting configuration
- \`search\`: Text search filter
- \`alertType\`: Filter by type (\`alarm\`, \`notification\`, \`ticket\`)
- \`alertImpact\`: Filter by impact level
- \`createdDate\`, \`updatedDate\`: Date range filters
- \`timezoneOffset\`: For date formatting
- \`venueIds\`: Filter by related venues

**Response:**
- Excel file with name format: \`Notifications-List-{Actionable|Historical}-{infraId}.xlsx\`
- Contains two sheets:
  1. Alert data sheet (\`Actionable\` or \`Historical\`)
  2. \`Column Info\` sheet with field descriptions

**Behavior:**
- Internally calls \`/infra/{id}/alerts\` endpoint with \`limit=5000\`, \`offset=0\`
- Auto-adds \`Id\` column and expands \`Affects\` to include \`Affected Entity\`, \`Summary\` to include \`Description\`
- Applies column ordering per \`defaultColumnsOrder\`
- Uses validated file path to prevent directory traversal attacks
- Streams file response and deletes from filesystem after send

**Error Responses:**
- \`404\`: Infrastructure device not found
- \`403\`: Insufficient permissions
- \`500\`: Export generation failure or file system error`
      })
      @tags("APIs")
      @oas.response.file()
      async exportInfraNotificationsListCsv(
        @param.path.number('id', { description: 'InfraId' }) infraId: number,
        @param(alertsColumnProperty) columns: string,
        @param(notificationOrderByProperty) orderBy: string,
        @param(statusNotificationProperty) status: string,
        @param({
            name: 'severity',
            in: 'query',
            required: true,
            description: 'Severity',
            schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
        })
        severity: string,
        @param(alertTypeFilterNotificationProperty) alertType: string,
        @param(impactFilterNotificationProperty) alertImpact: string,
        @param(createdDate) createdDate: string,
        @param(updatedDate) updatedDate: string,
        @param(timezoneOffset) timezoneOffset: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(venueIdAlertQueryProperty) venueIds: string,
        @inject(RestBindings.Http.RESPONSE) res: Response
      ): Promise<any | null> {
        try {
    
          let limit = 5000
          let offset = 0
          status = status ? status : 'open'
    
          var file = new excel.Workbook();
          const style = file.createStyle({
            alignment: {
              vertical: "top",
              horizontal: "left",
            },
          });
    
          const defaultColumnsOrder = [
            "Type",
            "Id",
            "Affects",
            "Summary",
            "Venue",
            "Created",
            "Severity"
          ];


          var colArr = Util.toArray(columns, false)
          colArr.push("Id")
          if(colArr?.includes('Affects')) colArr.push('Affected Entity')
          if(colArr?.includes('Summary')) colArr.push('Description')

          let columnArray = defaultColumnsOrder
            .filter((column: string) => colArr.includes(column.trim()))
    
          const queryParams = `?offset=${offset}&limit=${limit}${
            search ? `&search=${search}` : ""}${
            order ?  `&order=${order}` : ""}${
            orderBy ? `&orderBy=${orderBy}` : ""}${
            status ? `&status=${status}` : `&status=open`}${
            severity ? `&severity=${severity}` : `&severity=all`}${
            alertType ? `&alertType=${alertType}` : ""}${
            venueIds ? `&venueIds=${venueIds}` : ""}${
            alertImpact ? `&alertImpact=${alertImpact}` : ""}&getCount=true`
    
          const notificationsURL =
          `http://localhost:${process.env.PORT}/api/v1/infra/${infraId}/alerts` + queryParams;
    
          const fileName = `Notifications-List-${status == 'open' ? 'Actionable' : 'Historical'}-${infraId}.xlsx`
          const sheetName = `${status == 'open' ? 'Actionable' : 'Historical'}`
          var data = [] as any
    
          let notificationsRes: any = await this.apiClientReq.interMicroServiceCallUsingReq({method: "GET", url: notificationsURL,requestTimeoutMS: 20 * 1000});
          let dbRes = notificationsRes?.data?.response || []
    
          if (dbRes?.length > 0) {
            const {} = await PromisePool.withConcurrency(dbRes?.length)
              .for(dbRes)
              .process(async (element: any) => {
                var obj = {} as any;
    
                let alertImpact = element.alert_impact
                let alertType: string = element.alert_type
                let affectedEntities = element?.affected_entities
                alertType = alertType[0].toUpperCase() + alertType.slice(1)            
                let alertId: string = element.alert_id
                let id = alertType + ' ' + alertId 
      
                obj["Id"] = id
    
                if (columnArray?.includes("Type")) {
                  obj["Type"] = alertType ?? "";
                }
    
                if (columnArray?.includes("Summary")) {
                  obj["Summary"] = element?.display_name ?? "";
                }
    
                let venueNameArr:string[] = []
      
                if(columnArray?.includes("Venue") && ((element?.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) || element?.alert_type == 'ticket')) {
                  let venueName = element?.venue_name ?? ""
                  let venueId = element?.venue_id ?? ""
                  if(!venueId) 
                    venueNameArr.push('-')
                  else 
                    venueNameArr.push(`${venueName}`)
                }
                else if((element.alert_type == 'alarm' && element.alert_code.startsWith('ven')) || element.alert_type == 'notification') {
                  affectedEntities?.map((element:any) => {
                    element?.venues?.map((ele:any) => {
                      let venueId = ele?.venue_id
                      let venueName = ele?.venue_name
                      if(!venueId) 
                        venueNameArr.push('-')
                      else 
                        venueNameArr.push(`${venueName}`)
                    })
                  })
                }
    
                let venueName = venueNameArr.join(', ')
    
                if (columnArray?.includes("Venue")) {
                  obj["Venue"] = venueName ?? "";
                }
    
                let infraName = element?.affected_entities[0]?.infra_name
                let infraId = element?.affected_entities[0]?.infra_id
                let infraCategory = element?.affected_entities[0]?.infra_category == 'ap' ? 'AP' : element?.affected_entities[0]?.infra_category == 'switch' ? 'Switch' : ''
                let alertCode = element?.alert_code
                let metaData = element?.metadata_payload
    
                if (columnArray?.includes("Affects")) {
                  if(element.alert_type == 'notification') {
                    obj["Affects"] = venueName
                    obj["Affected Entity"] = 'Venue'
                  } 
    
    
                  else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) {
                    obj["Affects"] = `${infraName} (${infraId})`
                    obj["Affected Entity"] = infraCategory
                  }
    
                  else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('ven')) {
                    obj["Affects"] = venueName
                    obj["Affected Entity"] = 'Venue'
                  }
    
                  else if(element.alert_type == 'ticket') {
                    if(affectedEntities[0]?.hasOwnProperty('org_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.org_name} (${affectedEntities[0]?.org_id})`
                      obj["Affected Entity"] = 'Organization'
                    }
                    else if(affectedEntities[0]?.hasOwnProperty('venue_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.venue_name} (${affectedEntities[0]?.venue_id})`
                      obj["Affected Entity"] = 'Venue'
                    }
                    else if(affectedEntities[0]?.hasOwnProperty('infra_id')) {
                      obj["Affects"] = `${affectedEntities[0]?.infra_name} (${affectedEntities[0]?.infra_id})`
                      obj["Affected Entity"] = 'Infrastructure'
                    }
                  }
    
                }
    
                if (columnArray?.includes("Created")) {
                  obj["Created"] = element.created_at ?? "";
                }
                if (columnArray?.includes("Severity")) {
                  let severity = alertImpact == 0 ? 'Minor' : alertImpact == 1 ? 'Major' : alertImpact == 2 ? 'Critical' : ''
                  obj["Severity"] = severity
                }            
                data.push(obj);
              });
          }
    
          await this.createWorkSheetData(file, sheetName, columnArray, data, style)
          await this.createLegendSheetForNotificationsList(file, columnArray, style)
          file.write(fileName, (err: any, done: any) => {
            if (err) {
              this.error(
                `exportInfraNotificationCsv: infraID: ${infraId} ${
                  err.statusCode || err.status || 500
                } Error: ${JSON.stringify(err)}`
              )
            } else {
              const file = this.validateFileName(fileName)
    
              res.contentType(
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
              )
              res.setHeader(
                "Content-disposition",
                "attachment;filename=" + fileName
              )
              res.setHeader("Access-Control-Expose-Headers", "Content-Disposition")
              res.download(file, fileName)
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
              )
            }
          })
    
          return res
        }
        catch (e) {
          this.error(`exportNotificationsListCsv: Error: ${Util.stringifyError(error)}`)
          Util.throwInternalError(error)
        }
      }
      
      @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
      @get('/venues/{id}/alerts/count', {
          responses: {
              '200': {
                  description: 'successful operation',
                  content: {
                      'application/json': {
                          schema: {
                              title: 'VenueNotificationCount',
                              description: 'Notifications Count for Venue',
                              type: 'object',
                              properties:{
                                ...(Util._objectWithProperties(notificationCounts, [
                                  "actionable",
                                  "historical",
                                  "all",
                                  "critical",
                                  "major",
                                  "minor",
                                ]) as SchemaObject),
                              }
                          },
                      },
                  }
              }
          },
          summary: "Get alert counts for venue",
          description: `Returns aggregated alert counts for a venue, categorized by status and severity.

**Purpose:**
- Provide statistical breakdown of alerts affecting a venue
- Support counts for both actionable (\`open\`) and historical (\`acknowledge\`) alerts
- Include severity-based counts (\`critical\`, \`major\`, \`minor\`)

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have permission to access the venue's organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Venue ID (integer)

**Query Parameters:**
- \`status\`: Primary status filter - \`open\` (actionable) or \`acknowledge\` (historical)
- \`severity\`: Severity filter (\`all\`, \`critical\`, \`major\`, \`minor\`) - affects \`all\`, \`critical\`, \`major\`, \`minor\` counts
- \`search\`, \`alertType\`, \`alertImpact\`, \`createdDate\`, \`updatedDate\`, \`infraId\`: Filter criteria applied to all count queries

**Response:**
- \`actionable\`: Count of \`open\` alerts (when \`status=open\`) or \`open\` alerts from other table (when \`status=acknowledge\`)
- \`historical\`: Count of \`acknowledge\` alerts (when \`status=acknowledge\`) or \`acknowledge\` alerts from other table (when \`status=open\`)
- \`all\`: Total count matching \`status\` and all filters
- \`critical\`: Count with \`alert_impact=2\` matching \`status\` and filters
- \`major\`: Count with \`alert_impact=1\` matching \`status\` and filters
- \`minor\`: Count with \`alert_impact=0\` matching \`status\` and filters

**Behavior:**
- Executes optimized merged SQL query with \`UNION ALL\` to count from both \`alerts\` and \`closed_alerts\` tables in single pass
- Counts alerts where venue is directly affected or listed in \`affected_entities\` JSON
- Applies permission-based venue filtering for users with restricted access
- Uses \`FILTER\` clauses for efficient conditional aggregation

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions
- \`500\`: Internal server error or database query failure`
      })
      @tags("APIs")
      async getVenueNotificationsCount(
          @param.path.number('id', { description: 'VenueId' }) venueId: number,
          @param(notificationOrderByProperty) orderBy: string,
          @param(statusNotificationProperty) status: string,
          @param({
              name: 'severity',
              in: 'query',
              required: true,
              description: 'Severity',
              schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
          })
          severity: string,
          @param(alertTypeFilterNotificationProperty) alertType: string,
          @param(impactFilterNotificationProperty) alertImpact: string,
          @param(createdDate) createdDate: string,
          @param(updatedDate) updatedDate: string,
          @param(timezoneOffset) timezoneOffset: number,
          @param(searchProperty) search: string,
          @param(orderProperty) order: string,
          @param(offsetProperty) offset: number,
          @param(limitProperty) limit: number,
          @param(infraIdAlertQueryProperty) infraId: string
      ): Promise<any | null> {
          try {
  
              const checkExist: any = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true } });
              if (!checkExist) {
                  this.error(`getVenueNotifications: venueId: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                  Util.throwCustomError(
                      404,
                      ErrorMessage.VENUE_NOT_FOUND,
                      ErrorCode.VENUE_NOT_FOUND,
                  )
              }
  
              let orgId = checkExist?.orgId;
              let venueChildren = checkExist?.children;
              await this.orgUtil.verifyParent(orgId);
              this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId });
  
              offset = offset ? offset : offsetProperty.schema.default;
              limit = limit ? limit : limitProperty.schema.default;
              order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
              orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
              search = search ? search.trim().toLowerCase() : search
  
              let requiredInfras: Number[] = Util.toArray(infraId)
  
              if (orderBy == 'alert_id') {
                  orderBy = `alert_type ${order}, alert_id ${order}`
                  order = ``
              }
  
              let createDateQuery = ``
              let updateDateQuery = ``
  
              if (createdDate) {
                  const requiredCreateDate = Util.toArray(createdDate, false)
                  createDateQuery = await this.generateDate(requiredCreateDate, timezoneOffset, true)
              }
  
              if (updatedDate) {
                  const requiredUpdateDate = Util.toArray(updatedDate, false)
                  updateDateQuery = await this.generateDate(requiredUpdateDate, timezoneOffset, false)
              }
  
              // Alert Type Filter
              const requiredAlertType = Util.toArray(alertType, false)
              const selectedAlertTypeQuery: string = requiredAlertType.length ?
                  ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''
  
  
              // Alert Impact Filter
              const requiredImpact = Util.toArray(alertImpact, true)
              const selectedImpact: string = requiredImpact.length ?
                  ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''
  
  
              // Alert Impact Search Filter
              let impactSearchQuery = ``
              if (search) {
                  const impact: any = {
                      low: 0,
                      medium: 1,
                      high: 2
                  }
  
                  const impactArray: any = []
  
                  for (const key in impact) {
                      if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
                          impactArray.push(impact[key])
                      }
                  }
  
                  if (impactArray.length)
                      impactSearchQuery = `or (${impactArray.map((impact: any) => `alert_impact = ${impact}`).join(` or `)})`
              }
  
              search = search ? search.replace(/'/g, "''") : ''
  
              let infraIdQuery = infraId ? `and (infra_id in (${requiredInfras.join(',')}))` : ''
  
              // Search Box
              const searchQuery: string = search ? ` and (
              display_name ilike '%${search}%' or
              (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
              ${impactSearchQuery} or 
              "Venue".name ilike '%${search}%' or
              case when alert_type = 'notification' then (
              exists (
                select affected_entities from jsonb_array_elements(al.affected_entities) as ele
                where exists (
                select * from jsonb_array_elements(ele->'venues') as individual
                where individual->>'venue_name' ilike '%${search}%'
                )
              )) else (
              exists (
                select affected_entities from jsonb_array_elements(al.affected_entities) as ele
                where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
              )) end
              )` : ''
  
              //Gathering allowed venue list
              let allowedVenueListQuery = ''
  
              if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false) {
                  let allowedVenues = this.currentUser.venues
                  let permittedVenues: any = []
                  permittedVenues = allowedVenues?.map((ele: any) => {
                      return ele.venueId
                  })
                  if (permittedVenues.length) {
                      let allowedVenueList = permittedVenues.join(',')
                      allowedVenueListQuery = `and (al.venue_id in (${allowedVenueList}) or al.venue_id is null)`
                  } else return []
              }
  
              //console.log('allowed venues query:', allowedVenueListQuery)
  
              var severityQuery = '';
              if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
              else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
              else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }
  
              let tableName = status == 'open' ? 'alerts' : 'closed_alerts'
              let responseObj = {} as any;

              // Venue JOIN only needed when search is active ("Venue".name used in searchQuery)
              const venueJoin = searchQuery ? `left join "Venue" on ("Venue".venue_id = al.venue_id)` : ``;

              const venueDirectCondition = `(al.venue_id = ${venueId}${venueChildren?.length > 0 ? ` OR al.venue_id IN (${venueChildren.join(',')})` : ''})`;
              const venueIds = venueChildren?.length > 0 ? [venueId, ...venueChildren] : [venueId];
              const venueJsonCondition = venueIds.map((v: any) => `al.affected_entities @> '[{"venues": [{"venue_id": ${v}}]}]'`).join(' OR ');

              const mainAlias         = status == 'open' ? 'actionable' : 'historical';
              const otherTable        = status == 'open' ? 'closed_alerts' : 'alerts';
              const otherAlias        = status == 'open' ? 'historical' : 'actionable';
              const mainStatusFilter  = status == 'open' ? `alert_status = 'open'` : `alert_status = 'acknowledge'`;
              const otherStatusFilter = status == 'open' ? `alert_status = 'acknowledge'` : `alert_status = 'open'`;

              const mergedQuery = `
              SELECT
                  COUNT(*) FILTER (WHERE src = 'main' AND ${mainStatusFilter})::integer AS ${mainAlias},
                  COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}')::integer AS all,
                  COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 2)::integer AS critical,
                  COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 1)::integer AS major,
                  COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 0)::integer AS minor,
                  COUNT(*) FILTER (WHERE src = 'other' AND ${otherStatusFilter})::integer AS ${otherAlias}
              FROM (
                  SELECT 'main' AS src, id, alert_status, alert_impact
                  FROM ${tableName} al
                  ${venueJoin}
                  WHERE al.org_id = ${orgId}
                    AND ${venueDirectCondition}
                    ${infraIdQuery} ${allowedVenueListQuery} ${searchQuery} ${selectedAlertTypeQuery}
                    ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                  UNION ALL

                  SELECT 'main' AS src, id, alert_status, alert_impact
                  FROM ${tableName} al
                  ${venueJoin}
                  WHERE al.org_id = ${orgId}
                    AND al.venue_id IS NULL
                    AND (${venueJsonCondition})
                    ${infraIdQuery} ${allowedVenueListQuery} ${searchQuery} ${selectedAlertTypeQuery}
                    ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                  UNION ALL

                  SELECT 'other' AS src, id, alert_status, alert_impact
                  FROM ${otherTable} al
                  ${venueJoin}
                  WHERE al.org_id = ${orgId}
                    AND ${venueDirectCondition}
                    ${infraIdQuery} ${allowedVenueListQuery} ${searchQuery} ${selectedAlertTypeQuery}
                    ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                  UNION ALL

                  SELECT 'other' AS src, id, alert_status, alert_impact
                  FROM ${otherTable} al
                  ${venueJoin}
                  WHERE al.org_id = ${orgId}
                    AND al.venue_id IS NULL
                    AND (${venueJsonCondition})
                    ${infraIdQuery} ${allowedVenueListQuery} ${searchQuery} ${selectedAlertTypeQuery}
                    ${selectedImpact} ${createDateQuery} ${updateDateQuery}
              ) res
              `;

              const mergedRes = await this.DataSource.execute(mergedQuery);
              responseObj = mergedRes[0] ? mergedRes[0] : {};
              return responseObj;
          } catch (e) {
              this.error(`getVenueNotifications: venueId: ${venueId} Error: `,e)
              Util.throwInternalError(e)
          }
      }
      
      @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true } })
      @get('/infra/{id}/alerts/count', {
          responses: {
              '200': {
                  description: 'successful operation',
                  content: {
                      'application/json': {
                          schema: {
                              title: 'InfraNotificationCount',
                              description: 'Notifications Count for Infra',
                              type: 'object',
                              properties:{
                                ...(Util._objectWithProperties(notificationCounts, [
                                  "actionable",
                                  "all",
                                  "critical",
                                  "major",
                                  "minor",
                                  "historical",
                                ]) as SchemaObject),
                              }
                          },
                      },
                  }
              }
          },
          summary: "Get alert counts for infrastructure",
          description: `Returns aggregated alert counts for an infrastructure device, categorized by status and severity.

**Purpose:**
- Provide statistical breakdown of alerts affecting a specific infrastructure device
- Support counts for both actionable (\`open\`) and historical (\`acknowledge\`) alerts
- Include severity-based counts (\`critical\`, \`major\`, \`minor\`)

**Key Validations:**
- Infrastructure device with specified \`id\` must exist and be active
- User must have permission to access the device's organization
- Verifies venue-level access permissions

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`status\`: Primary status filter - \`open\` (actionable) or \`acknowledge\` (historical)
- \`severity\`: Severity filter (\`all\`, \`critical\`, \`major\`, \`minor\`) - affects \`all\`, \`critical\`, \`major\`, \`minor\` counts
- \`search\`, \`alertType\`, \`alertImpact\`, \`createdDate\`, \`updatedDate\`, \`venueIds\`: Filter criteria applied to all count queries

**Response:**
- \`actionable\`: Count of \`open\` and \`enabled=true\` alerts (when \`status=open\`) or \`open\` and \`enabled=true\` alerts from other table (when \`status=acknowledge\`)
- \`historical\`: Count of \`acknowledge\` alerts (when \`status=acknowledge\`) or \`acknowledge\` alerts from other table (when \`status=open\`)
- \`all\`: Total count matching \`status\` and all filters (with \`enabled=true\` filter for \`status=open\`)
- \`critical\`: Count with \`alert_impact=2\` matching \`status\` and filters
- \`major\`: Count with \`alert_impact=1\` matching \`status\` and filters
- \`minor\`: Count with \`alert_impact=0\` matching \`status\` and filters

**Behavior:**
- Executes optimized merged SQL query with \`UNION ALL\` to count from both \`alerts\` and \`closed_alerts\` tables in single pass
- For \`status=open\`: Filters alerts where infrastructure is enabled (\`enabled=true\`)
- Counts alerts where infrastructure is directly affected (\`infra_id\` match) or nested in \`affected_entities\` JSON
- Uses \`FILTER\` clauses for efficient conditional aggregation
- Optimizes JOINs: Only joins \`Venue\` and \`Infrastructure\` tables when \`search\` is active

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions
- \`500\`: Internal server error or database query failure`
      })
      @tags("APIs")
      async getInfraNotificationsCount(
          @param.path.number('id', { description: 'InfraId' }) infraId: number,
          @param(notificationOrderByProperty) orderBy: string,
          @param(statusNotificationProperty) status: string,
          @param({
              name: 'severity',
              in: 'query',
              required: true,
              description: 'Severity',
              schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
          })
          severity: string,
          @param(alertTypeFilterNotificationProperty) alertType: string,
          @param(impactFilterNotificationProperty) alertImpact: string,
          @param(createdDate) createdDate: string,
          @param(updatedDate) updatedDate: string,
          @param(timezoneOffset) timezoneOffset: number,
          @param(searchProperty) search: string,
          @param(orderProperty) order: string,
          @param(offsetProperty) offset: number,
          @param(limitProperty) limit: number,
          @param(venueIdAlertQueryProperty) venueIds: string
      ): Promise<any | null> {
          try {
  
              const checkExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infraId, isActive: true } });
              if (!checkExist) {
                  this.error(`getInfraNotifications: infraId: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                  Util.throwCustomError(
                      404,
                      ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                      ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                  )
              }
  
              let orgId = checkExist?.orgId;
              await this.orgUtil.verifyParent(orgId);
              this.orgUtil.verifyVenueLevel({ sessionId: orgId });
  
              offset = offset ? offset : offsetProperty.schema.default;
              limit = limit ? limit : limitProperty.schema.default;
              order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
              orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
              search = search ? search.trim().toLowerCase() : search
  
              if (orderBy == 'alert_id') {
                  orderBy = `alert_type ${order}, alert_id ${order}`
                  order = ``
              }
  
              let createDateQuery = ``
              let updateDateQuery = ``
  
              if (createdDate) {
                  const requiredCreateDate = Util.toArray(createdDate, false)
                  createDateQuery = await this.generateDate(requiredCreateDate, timezoneOffset, true)
              }
  
              if (updatedDate) {
                  const requiredUpdateDate = Util.toArray(updatedDate, false)
                  updateDateQuery = await this.generateDate(requiredUpdateDate, timezoneOffset, false)
              }
  
              // Alert Type Filter
              const requiredAlertType = Util.toArray(alertType, false)
              const selectedAlertTypeQuery: string = requiredAlertType.length ?
                  ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''
  
  
              // Alert Impact Filter
              const requiredImpact = Util.toArray(alertImpact, true)
              const selectedImpact: string = requiredImpact.length ?
                  ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''
  
              let requiredVenues: Number[] = Util.toArray(venueIds)
              let venueIdQuery = requiredVenues?.length ? `and (al.venue_id in (${requiredVenues.join(',')}) or array[${requiredVenues.join(',')}] && al.affected_venues)` : ''
    
              // Alert Impact Search Filter
              let impactSearchQuery = ``
              if (search) {
                  const impact: any = {
                      low: 0,
                      medium: 1,
                      high: 2
                  }
  
                  const impactArray: any = []
  
                  for (const key in impact) {
                      if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
                          impactArray.push(impact[key])
                      }
                  }
  
                  if (impactArray.length)
                      impactSearchQuery = `or (${impactArray.map((impact: any) => `alert_impact = ${impact}`).join(` or `)})`
              }
  
              search = search ? search.replace(/'/g, "''") : ''
  
              // Search Box
              const searchQuery: string = search ? ` and (
              display_name ilike '%${search}%' or
              (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
              ${impactSearchQuery} or 
              "Venue".name ilike '%${search}%' or 
              infra.infra_display_name ilike '%${search}%' or
              case when alert_type = 'notification' then (
              exists (
                select affected_entities from jsonb_array_elements(al.affected_entities) as ele
                where exists (
                select * from jsonb_array_elements(ele->'venues') as individual
                where individual->>'venue_name' ilike '%${search}%'
                )
              )) else (
              exists (
                select affected_entities from jsonb_array_elements(al.affected_entities) as ele
                where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
              )) end
              )` : ''
  
              var severityQuery = '';
              if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
              else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
              else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }
  
              let tableName = status == 'open' ? 'alerts' : 'closed_alerts'
              let responseObj = {} as any;

              // Both JOINs are only needed when search is active:
              //   "Venue" JOIN  → "Venue".name used in searchQuery
              //   "Infrastructure" JOIN → infra.infra_display_name used in searchQuery
              // infra.enabled is already known from checkExist.enabled — used as a literal on the no-search path.
              // NOTE: venue pre-filter cannot be applied to short-circuit the JSONB EXISTS because
              // historical alerts (closed_alerts) include alerts from venues the infra was previously in.
              const venueJoin = searchQuery
                  ? `left join "Venue" on ("Venue".venue_id = al.venue_id)`
                  : ``;
              const infraJoin = searchQuery
                  ? `left join "Infrastructure" infra on (infra.infra_item_id = ${infraId})`
                  : ``;
              const enabledValue = searchQuery ? `infra.enabled` : `${checkExist.enabled}`;

                  const enabledFilter    = status == 'open' ? `AND enabled = true` : ``;
                  const mainAlias        = status == 'open' ? 'actionable' : 'historical';
                  const otherTable       = status == 'open' ? 'closed_alerts' : 'alerts';
                  const otherAlias       = status == 'open' ? 'historical' : 'actionable';
                  const mainStatusFilter = status == 'open'
                      ? `alert_status = 'open' AND enabled = true`
                      : `alert_status = 'acknowledge'`;
                  const otherStatusFilter = status == 'open'
                      ? `alert_status = 'acknowledge'`
                      : `alert_status = 'open' AND enabled = true`;

                  const mergedQuery = `
                  SELECT
                      COUNT(*) FILTER (WHERE src = 'main' AND ${mainStatusFilter})::integer AS ${mainAlias},
                      COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' ${enabledFilter})::integer AS all,
                      COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 2 ${enabledFilter})::integer AS critical,
                      COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 1 ${enabledFilter})::integer AS major,
                      COUNT(*) FILTER (WHERE src = 'main' AND alert_status = '${status}' AND alert_impact = 0 ${enabledFilter})::integer AS minor,
                      COUNT(*) FILTER (WHERE src = 'other' AND ${otherStatusFilter})::integer AS ${otherAlias}
                  FROM (
                      SELECT 'main' AS src, id, alert_status, alert_impact, ${enabledValue} AS enabled
                      FROM ${tableName} al
                      ${venueJoin}
                      ${infraJoin}
                      WHERE al.org_id = ${orgId}
                        AND al.infra_id = ${infraId}
                        ${venueIdQuery} ${searchQuery} ${selectedAlertTypeQuery}
                        ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                      UNION ALL

                      SELECT 'main' AS src, id, alert_status, alert_impact, ${enabledValue} AS enabled
                      FROM ${tableName} al
                      ${venueJoin}
                      ${infraJoin}
                      WHERE al.org_id = ${orgId}
                        AND al.infra_id IS NULL
                        AND al.affected_entities @> '[{"venues": [{"infrastructure": [{"infra_id": ${infraId}}]}]}]'
                        ${venueIdQuery} ${searchQuery} ${selectedAlertTypeQuery}
                        ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                      UNION ALL

                      SELECT 'other' AS src, id, alert_status, alert_impact, ${enabledValue} AS enabled
                      FROM ${otherTable} al
                      ${venueJoin}
                      ${infraJoin}
                      WHERE al.org_id = ${orgId}
                        AND al.infra_id = ${infraId}
                        ${venueIdQuery} ${searchQuery} ${selectedAlertTypeQuery}
                        ${selectedImpact} ${createDateQuery} ${updateDateQuery}

                      UNION ALL

                      SELECT 'other' AS src, id, alert_status, alert_impact, ${enabledValue} AS enabled
                      FROM ${otherTable} al
                      ${venueJoin}
                      ${infraJoin}
                      WHERE al.org_id = ${orgId}
                        AND al.infra_id IS NULL
                        AND al.affected_entities @> '[{"venues": [{"infrastructure": [{"infra_id": ${infraId}}]}]}]'
                        ${venueIdQuery} ${searchQuery} ${selectedAlertTypeQuery}
                        ${selectedImpact} ${createDateQuery} ${updateDateQuery}
                  ) res
                  `;

                  const mergedRes = await this.DataSource.execute(mergedQuery);
                  responseObj = mergedRes[0] ? mergedRes[0] : {};
                  return responseObj;
  
          } catch (e) {
              this.error(`getInfraNotifications: infraId: ${infraId} Error: `,e)
              Util.throwInternalError(e)
          }
      }    
}
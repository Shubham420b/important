import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, param, Request, response, RestBindings, tags } from '@loopback/rest';
import PromisePool from "@supercharge/promise-pool/dist";
import { graphTableSingleDaySuffix, freqOneDay } from "../../constants";
import { DbDataSource } from "../../datasources"
import { venueStateMapping } from "../../global";
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, venuestateQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, infraStatusQueryProperty, tasksQueryProperty, infraTypeQueryProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { GraphService } from "../../services/graph.service";
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { APIClient, APIClientBindings } from "../../components";

export class TelemetryVenueAssociationController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    searchByVenueState(searchString: string | undefined) {
        try {

            if (!searchString) {
                return []
            }
            const searchForVenueState: any = Object.keys(venueStateMapping)
            return searchForVenueState.reduce((acc: any, item: any) => {
                if (item.toLowerCase().includes(searchString.toLowerCase())) {
                    acc.push(venueStateMapping[item])
                }
                return acc
            }, [])
        } catch (e) {
            return []
        }
    }

    helper(root: any, parentPath: any, venueId: number, index: number): any {

        if (Array.isArray(root)) {
            var obj = root.find(function (it) {
                return it.venueId === venueId && !it?.infraItemId
            })
            if (obj) {
                if (index == parentPath?.length) {
                    return obj;
                } else {
                    return this.helper(obj, parentPath, parentPath[index], index + 1);
                }
            }
            return obj;
        } else {

            if (root.venueId == venueId && !root?.infraItemId) {
                if (index == parentPath?.length) {
                    return root;
                } else {
                    return this.helper(root?.children, parentPath, parentPath[index], index + 1);
                }
            } else {
                return this.helper(root?.children, parentPath, parentPath[index - 1], index);
            }
        }

    }

    buildTree(obj: any, root: any) {
        var res = null;
        const parentPath = obj?.parentPath || [];
        if (!parentPath || !parentPath?.length) {
            root.push({ ...obj });
        } else {
            res = this.helper(root, parentPath, parentPath[0], 1);
            if (res) {
                res.children?.push({ ...obj });
            }
        }
    }

    buildHierarchy(data: any, root: any, searchInfras: boolean = false) {
        if (!data?.length) {
            return [];
        }
        if (searchInfras) {
            const infraData: Map<number, any[]> = new Map<number, any[]>();
            for (let i = 0; i < data.length; i++) {
                if (!data[i]?.infraItemId) {
                    data[i].children = infraData.get(data[i].venueId) || [];
                    this.buildTree(data[i], root);
                } else {
                    const _infra = infraData.get(data[i].venueId) || [];
                    _infra.push(data[i]);
                    infraData.set(data[i].venueId, _infra);
                }
            }
        } else {
            for (let i = 0; i < data.length; i++) {
                this.buildTree({ ...data[i], children: [] }, root);
            }
        }



        return root;
    }

    fetchData(data: any, fields: { traffic: boolean, clients: boolean, cost: boolean, quoted: boolean, proposals: boolean, firmware: boolean, ticket: boolean, infraFirmware: boolean }, firmwareRes: any, ticketRes: any, quoteRes: any, trafficRes: any, clientRes: any, trafficResInfra: any, clientResInfra: any, firmwareInfraRes: any) {
        return data.map((item: any) => {
            let { traffic, clients, cost, quoted, proposals, firmware, ticket, infraFirmware } = fields;

            if (item.infraItemId) {
                const _trafficRes = trafficResInfra[item?.macAddress];
                if (_trafficRes && _trafficRes?.length == 2) {
                    item['uplink'] = _trafficRes[0]
                    item['downlink'] = _trafficRes[1]
                }
                if (clients) {
                    item["clients"] = clientResInfra[item?.macAddress] || [];
                }

                if (firmware && firmwareInfraRes) {
                    for (let i = 0; i < firmwareInfraRes?.length; i++) {

                        if (firmwareInfraRes[i]?.infraItemId == item.infraItemId) {
                            item['firmwareVersion'] = firmwareInfraRes[i]?.firmwareVersion;
                            item['firmwareStatus'] = firmwareInfraRes[i]?.firmwareStatus;
                            item['scheduleId'] = firmwareInfraRes[i]?.scheduleId;
                            item['scheduleDate'] = firmwareInfraRes[i]?.scheduleDate;
                            item['scheduleSnoozed'] = firmwareInfraRes[i]?.scheduleSnoozed;
                            item['defaultSchedule'] = firmwareInfraRes[i]?.defaultSchedule;
                            item['venueTimezone'] = firmwareInfraRes[i]?.venueTimezone;
                        }
                    }
                }
                return item;
            }


            if (traffic) {
                const _trafficRes = trafficRes[item?.venueId];
                if (_trafficRes && _trafficRes?.length == 2) {
                    item['uplink'] = _trafficRes[0]
                    item['downlink'] = _trafficRes[1]
                }
            }

            if (clients) {
                item["clients"] = clientRes[item?.venueId] || [];
            }

            if (ticket && ticketRes) {
                for (let i = 0; i < ticketRes?.length; i++) {
                    if (ticketRes[i]?.venueId == item.venueId) {
                        item['tickets'] = ticketRes[i]?.tickets;
                    }
                }
            }

            if (firmware && firmwareRes) {
                for (let i = 0; i < firmwareRes?.length; i++) {
                    if (firmwareRes[i]?.venueId == item.venueId) {
                        item['firmwareVersion'] = firmwareRes[i]?.firmwareVersion;
                        item['previousVersion'] = firmwareRes[i]?.previousVersion;
                        item['firmwareStatus'] = firmwareRes[i]?.firmwareStatus;
                        item['firmwareCount'] = firmwareRes[i]?.firmwareCount;
                        item['scheduleId'] = firmwareRes[i]?.scheduleId;
                        item['scheduleDate'] = firmwareRes[i]?.scheduleDate;
                        item['scheduleSnoozed'] = firmwareRes[i]?.scheduleSnoozed;
                        item['defaultSchedule'] = firmwareRes[i]?.defaultSchedule;
                        item['venueTimezone'] = firmwareRes[i]?.venueTimezone;
                    }
                }
            }

            if (quoteRes) {
                for (let i = 0; i < quoteRes?.length; i++) {
                    if (quoteRes[i]?.venueId == item.venueId) {
                        if (cost) {
                            item['cost'] = quoteRes[i]?.cost;
                        }
                        if (quoted) {
                            item['quoted'] = quoteRes[i]?.proposed;
                        }
                        if (proposals) {
                            //if (item.venueType == 1) {
                                item['proposalCount'] = quoteRes[i]?.proposal + quoteRes[i]?.childrenProposal;
                            //} else {
                            //    item['proposalCount'] = quoteRes[i]?.proposal;
                            //}
                        }
                    }
                }
            }
            return item;

        })
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venuelist')
    @tags("APIs")
    @response(200, {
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
    )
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
            description: 'List of columns with comma seperated [Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks,MAC Address, UpTime, Statistics, Room, Speedtest, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Offline', 'Design', 'Deployment', 'Live', 'Disabled', 'Pending Tasks', 'Completed', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated'], default: 'All' },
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'State', 'Room', 'Country', 'In-Service', 'Infrastructure', 'Status', 'UpTime', 'AP Profile','RF Profile', 'Switch Profile','Private IP', 'Public IP'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(countryQueryProperty) country: string,
        @param(operationsQueryProperty) operations: string,
        @param(venuestateQueryProperty) state: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param({
            name: 'forAssociation',
            in: 'query',
            description: 'For association section',
            schema: { type: 'boolean', default: false }
        })
        forAssociation: boolean,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraStatusQueryProperty) status: string,

    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            filter = filter ? filter : 'All';
            viewType = viewType ? viewType : 'Network'
            orderBy = orderBy ? orderBy : 'venue_id';
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search
            columns = columns ? columns.trim() : '';
            operations = operations ? operations.trim() : operations;
            let orderKeyInfra = orderBy ? orderBy : 'infra_item_id';
            const orgFields = forAssociation ? ['orgId', 'orgTypeId'] : ['orgId', 'orgTypeId', 'children']
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true }, fields: orgFields });
            if (!orgRes) {
                this.error(`getVenueList: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            const validateOrg = await this.orgUtil.verifyParent(id);

            this.orgUtil.verifyVenueLevel({});

            const org_acc: number[] = orgRes?.children || [];
            const isMSP: boolean = orgRes?.orgTypeId == 2;
            const orgTypeList: string = orgRes?.orgTypeId == 1 ? '1,3' : '3';
            if (isMSP && forAssociation) {
                return [];
            }
            const __ = (() => {
                if (forAssociation) {
                    columns += ',Infrastructure'
                    switch (viewType) {
                        case 'Network':
                            columns += ',Operations'
                            break;
                        case 'Deployment':
                            columns += ',Tasks'
                            break;
                        default:

                    }
                }
            })();
            const needHierarchy: boolean = (() => {
                if (filter != 'All' || (search && search != null) || country || operations || state || firmwareVersion || status) {
                    return true;
                }
                return false;
            })();

            const { filterCurrentOrg, allowedVenues, buildHierarchy }: any = (() => {
                if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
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
                if (forAssociation) {
                    return { orglist: [], proceed: true }
                }
                let orglist = Util.toArray(orgIds);
                if (!orglist?.length && !filterCurrentOrg)
                    return { orglist, proceed: true };
                const org_set: Set<number> = new Set(org_acc);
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
            const viewOrgColumns: Set<string> = new Set(['org_id', 'org_type_id']);
            const viewVenueFields: Set<string> = new Set(['venue_id', 'org_id', 'name', 'parent_venue_id', 'parent_path', 'venue_type', 'leaf_node']);
            const viewVenueFieldsDesc: Map<string, string> = new Map();
            viewVenueFieldsDesc.set('venue_id', 'venue.venue_id')
            viewVenueFieldsDesc.set('org_id', 'venue.org_id')

            const viewVenueCombinedFields: Set<string> = new Set([...viewVenueFields]);
            const viewVenueCombinedFieldsDesc: Map<string, string> = new Map();
            viewVenueCombinedFieldsDesc.set('venue_id', 'venue_id as "venueId"');
            viewVenueCombinedFieldsDesc.set('org_id', 'org_id as "orgId"');
            viewVenueCombinedFieldsDesc.set('name', 'name as "venueName"');
            viewVenueCombinedFieldsDesc.set('parent_venue_id', 'parent_venue_id as "parentVenueId"');
            viewVenueCombinedFieldsDesc.set('parent_path', 'parent_path as "parentPath"');
            viewVenueCombinedFieldsDesc.set('venue_type', 'venue_type as "venueType"');
            viewVenueCombinedFieldsDesc.set('leaf_node', 'leaf_node as "leafNode"');

            let viewOrgVenueJoin: string = `inner join org_list org on org.org_id = venue.org_id`
            let viewInfraVenueJoin: string = '';
            let viewOptVenueJoin: string = '';
            let viewInfraOptJoin: string = '';
            let searchInfras: boolean = false;
            const viewInfraFields: Set<string> = new Set();
            const infraFieldsList: Set<string> = new Set();

            const infraFieldsMap: Map<string, string> = new Map();
            const viewVenueFilter: Set<string> = new Set(['venue.is_active = true']);
            const viewVenueHavingFilter: Set<string> = new Set();

            const viewInfraFilter: Set<string> = new Set<string>();

            const buildCaptionForNetandDeploy = (hideCaption: boolean = false) => {
                viewInfraVenueJoin = `left join infras on
                (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

                ['infra_item_id', 'venue_id', 'status', 'real_infra', 'infra_category']
                    .forEach(viewInfraFields.add, viewInfraFields);

                ['onlineinfras', 'totalrealinfras', 'totalinfras', 'offlineap', 'offlineswitch', 'ap_count', 'switch_count']
                    .forEach(viewVenueFields.add, viewVenueFields);
                ['onlineinfras', 'offlineap', 'offlineswitch', 'ap_count', 'switch_count']
                    .forEach(viewVenueCombinedFields.add, viewVenueCombinedFields);

                viewVenueFieldsDesc
                    .set('onlineinfras', "count(distinct infra_item_id) filter(where status = 'connected')::integer as onlineinfras")
                    .set('totalrealinfras', "count(distinct infra_item_id) filter(where real_infra = true)::integer as totalrealinfras")
                    .set('totalinfras', "count(distinct infra_item_id)::integer as totalinfras")
                    .set('offlineap', "count(distinct infra_item_id) filter(where infra_category = 1 and status = 'disconnected')::integer as offlineap")
                    .set('offlineswitch', "count(distinct infra_item_id) filter(where infra_category = 2 and status = 'disconnected')::integer as offlineswitch")
                    .set('ap_count', "count(distinct infra_item_id) filter(where infra_category = 1)::integer as ap_count")
                    .set('switch_count', "count(distinct infra_item_id) filter(where infra_category = 2)::integer as switch_count");

                viewVenueCombinedFieldsDesc
                    .set('onlineinfras', 'onlineinfras as "onlineInfras"')
                    .set('offlineap', 'offlineap as "offlineAP"')
                    .set('offlineswitch', 'offlineswitch as "offlineSwitch"')
                    .set('ap_count', 'ap_count as "apCount"')
                    .set('switch_count', 'switch_count as "switchCount"');

                if (hideCaption) {
                    viewVenueFields.delete('totalrealinfras')
                    viewVenueFields.delete('offlineap')
                    viewVenueFields.delete('offlineswitch')

                    viewVenueCombinedFields.delete('offlineap')
                    viewVenueCombinedFields.delete('offlineswitch')
                    viewVenueCombinedFields.delete('offlineap')

                    if (!forAssociation && columns && !columns.includes('Tasks')) {
                        viewVenueCombinedFields.delete('ap_count')
                        viewVenueCombinedFields.delete('switch_count')

                        viewVenueFieldsDesc.set('ap_count', '0 as ap_count')
                        viewVenueFieldsDesc.set('switch_count', "count(distinct infra_item_id)::integer as switch_count");

                    }
                }

            }
            const buildOptForNet = (havingFilter: boolean = false) => {
                viewOptVenueJoin = `left join alert on
                (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`
                if (havingFilter) {
                    return;
                }
                const _list = ['ticket', 'alarm', 'notification'];
                _list.forEach(viewVenueFields.add, viewVenueFields);
                viewVenueFieldsDesc
                    .set('ticket', "count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket")
                    .set('alarm', "count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm")
                    .set('notification', "count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification");

                _list.forEach(viewVenueCombinedFields.add, viewVenueCombinedFields);

                viewVenueCombinedFieldsDesc
                    .set('ticket', 'ticket as "optTicketCount"')
                    .set('alarm', 'alarm as "optAlarmCount"')
                    .set('notification', 'notification as "optScheduleCount"')
            }
            const buildTask = (havingFilter: boolean = false) => {
                viewInfraVenueJoin = `left join infras on
                (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

                ['infra_item_id', 'venue_id', 'infra_category', 'installed', 'photos', 'initialized', 'validated']
                    .forEach(viewInfraFields.add, viewInfraFields)
                if (havingFilter) {
                    return;
                }
                const _list = ['pendingtasks', 'totaltasks']
                _list.forEach(viewVenueFields.add, viewVenueFields);
                _list.forEach(viewVenueCombinedFields.add, viewVenueCombinedFields);

                viewVenueFieldsDesc
                    .set('pendingtasks', "(count(distinct infra_item_id) filter (where infras.installed = false)+count(distinct infra_item_id) filter (where infras.photos = false)+count(distinct infra_item_id) filter (where infras.initialized = false)+count(distinct infra_item_id) filter (where infras.validated = false))::integer as pendingtasks")
                    .set('totaltasks', "(count(distinct infra_item_id) filter (where infras.installed is not null)+count(distinct infra_item_id) filter (where infras.photos is not null)+count(distinct infra_item_id) filter (where infras.initialized is not null)+count(distinct infra_item_id) filter (where infras.validated is not null))::integer as totaltasks")
                viewVenueCombinedFieldsDesc
                    .set('pendingtasks', `pendingtasks as "pendingTasks"`)
                    .set('totaltasks', `totaltasks as "totalTasks"`)
            }
            const addOrgName = () => {
                viewOrgColumns.add('display_name');
                viewVenueFields.add('orgname');
                viewVenueFieldsDesc.set('orgname', 'min(display_name) as orgname');
                viewVenueCombinedFields.add('orgname');
                viewVenueCombinedFieldsDesc.set('orgname', 'orgname as "orgName"');
            }
            const buildInfrasearch = () => {
                const sortingFieldInfraList: Map<string, string> = new Map();
                sortingFieldInfraList.set('Name', 'lower(infra_display_name)');
                sortingFieldInfraList.set('Status', 'status');
                ['infra_item_id', 'org_id', 'venue_id', 'infra_display_name', 'infra_category', 'type', 'status', 'infra_type_id', 'source_id']
                    .map(viewInfraFields.add, viewInfraFields);


                infraFieldsMap.set('type', 'type')
                infraFieldsMap.set('status', 'status')
                infraFieldsMap.set('"infraItemId"', 'infra_item_id as "infraItemId"')
                infraFieldsMap.set('"orgId"', 'org_id as "orgId"')
                infraFieldsMap.set('"venueId"', 'venue_id  as "venueId"')
                infraFieldsMap.set('"infraDisplayName"', 'infra_display_name as "infraDisplayName"')
                infraFieldsMap.set('"infraCategory"', 'infra_category as "infraCategory"')
                infraFieldsMap.set('"infraTypeId"', 'infra_type_id as "infraTypeId"')
                infraFieldsMap.set('"sourceId"', 'source_id as "sourceId"')



                if (viewType == 'Network' && !columns) {
                    viewInfraFields.add('last_status_at')
                    viewInfraFields.add('mac_address')

                    infraFieldsMap.set('"lastStatusAt"', 'last_status_at as "lastStatusAt"')
                    infraFieldsMap.set('"macAddress"', 'mac_address as "macAddress"')

                    sortingFieldInfraList.set('UpTime', 'last_status_at');

                    viewInfraFields.add('private_ip')
                    infraFieldsMap.set('"privateIP"', 'private_ip as "privateIP"')
                    sortingFieldInfraList.set('Private IP', 'inet(private_ip)');


                } else if (viewType == 'Business' && !columns) {

                } else if (viewType == 'Deployment' && !columns) {

                    ['mac_address', 'initialized', 'installed', 'photos', 'validated', 'room', 'country', 'speed_test_result']
                        .map(viewInfraFields.add, viewInfraFields);



                    infraFieldsMap.set('initialized', 'initialized')
                    infraFieldsMap.set('installed', 'installed')
                    infraFieldsMap.set('photos', 'photos')
                    infraFieldsMap.set('validated', 'validated')
                    infraFieldsMap.set('room', 'room')
                    infraFieldsMap.set('country', 'country')
                    infraFieldsMap.set('"macAddress"', 'mac_address as "macAddress"')
                    infraFieldsMap.set('"speedTestResult"', 'speed_test_result as "speedTestResult"')

                }
                viewInfraFields.add('mac_address')
                if (columns && columns?.includes('Traffic'))
                    infraFieldsMap.set('"macAddress"', 'mac_address as "macAddress"')

                // For selected columns
                if (columns) {
                    if (columns?.includes('MAC Address')) {
                        viewInfraFields.add('mac_address')
                        infraFieldsMap.set('"macAddress"', 'mac_address as "macAddress"')
                    }
                    if (columns?.includes('UpTime')) {
                        viewInfraFields.add('last_status_at')
                        infraFieldsMap.set('"lastStatusAt"', 'last_status_at as "lastStatusAt"')

                        sortingFieldInfraList.set('UpTime', 'last_status_at');
                    }
                    if (columns?.includes('Tasks')) {
                        ['initialized', 'installed', 'photos', 'validated', 'speed_test_result']
                            .map(viewInfraFields.add, viewInfraFields);


                        infraFieldsMap.set('initialized', 'initialized')
                        infraFieldsMap.set('installed', 'installed')
                        infraFieldsMap.set('photos', 'photos')
                        infraFieldsMap.set('validated', 'validated')
                        infraFieldsMap.set('"speedTestResult"', 'speed_test_result as "speedTestResult"')

                    }
                    if (columns?.includes('Room')) {
                        viewInfraFields.add('room')
                        infraFieldsMap.set('room', 'room')
                        sortingFieldInfraList.set('Room', 'lower(room)')
                    }
                    if (columns?.includes('Country')) {
                        viewInfraFields.add('country')
                        infraFieldsMap.set('country', 'country')
                        sortingFieldInfraList.set('Country', 'lower(country)')
                    }
                    if (columns?.includes('Speedtest')) {
                        viewInfraFields.add('speed_test_result')
                        infraFieldsMap.set('"speedTestResult"', 'speed_test_result as "speedTestResult"')
                    }
                    if (columns?.includes('Private IP')) {
                        viewInfraFields.add('private_ip')
                        infraFieldsMap.set('"privateIP"', 'private_ip as "privateIP"')
                        sortingFieldInfraList.set('Private IP', 'inet(private_ip)');
                    }
                    if (columns?.includes('Public IP')) {
                        viewInfraFields.add('public_ip')
                        infraFieldsMap.set('"publicIP"', 'public_ip as "publicIP"')
                        sortingFieldInfraList.set('Public IP', 'inet(public_ip)')
                    }
                    if (columns?.includes('AP Profile')) {
                        viewInfraFields.add('ap_profile')
                        infraFieldsMap.set('"apProfile"', 'ap_profile as "apProfile"')
                        sortingFieldInfraList.set('AP Profile', 'lower(ap_profile)')

                        viewInfraFields.add('ap_profile_id')
                        infraFieldsMap.set('"apProfileId"', 'ap_profile_id as "apProfileId"')
                    }
                    if (columns?.includes('Switch Profile')) {
                        viewInfraFields.add('switch_profile')
                        infraFieldsMap.set('"switchProfile"', 'switch_profile as "switchProfile"')
                        sortingFieldInfraList.set('Switch Profile', 'lower(switch_profile)')

                        viewInfraFields.add('switch_profile_id')
                        infraFieldsMap.set('"switchProfileId"', 'switch_profile_id as "switchProfileId"')
                    }
                    if (columns?.includes('RF Profile')) {
                        viewInfraFields.add('rf_profile')
                        infraFieldsMap.set('"rfProfile"', 'rf_profile as "rfProfile"')
                        sortingFieldInfraList.set('RF Profile', 'lower(rf_profile)')

                        viewInfraFields.add('rf_profile_id')
                        infraFieldsMap.set('"rf_profile_id"', 'rf_profile_id as "rfProfileId"')
                    }
                    if (columns?.includes('Radio 2G')) {
                        viewInfraFields.add(`radio_2g`)
                        infraFieldsMap.set('"radio_2g"', 'radio_2g as "radio2G"')
                    }
                    if (columns?.includes('Radio 5G')) {
                        viewInfraFields.add(`radio_5g`)
                        infraFieldsMap.set('"radio5G"', 'radio_5g as "radio5G"')
                    }
                    if (columns?.includes('Radio 6G')) {
                        viewInfraFields.add(`radio_6g`)
                        infraFieldsMap.set('"radio6G"', 'radio_6g as "radio6G"')
                    }
                }
                if (infraCategory == 'AP') {
                    viewInfraFilter.add('infra_category = 1')
                } else if (infraCategory == 'SWITCH') {
                    viewInfraFilter.add('infra_category = 2')
                }
                if (orderKeyInfra == 'Name') {
                    orderBy = 'lower(name)'
                } else {
                    orderBy = 'venue_id'
                }
                const _orderKeyValue = sortingFieldInfraList.get(orderKeyInfra);
                if (_orderKeyValue) {
                    if (orderKeyInfra == 'UpTime') {
                        if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
                    }
                    orderKeyInfra = _orderKeyValue;
                } else {
                    orderKeyInfra = 'infra_item_id';
                }
                switch (filter) {
                    case 'Issues':
                        viewInfraOptJoin = `join (select infra_id, affected_infras from alerts where alert_status = 'open' and alert_type = 'alarm') alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`
                        break;
                    case 'Offline':
                        viewInfraFilter.add("status = 'disconnected'")
                        break;
                    case 'Online':
                        viewInfraFilter.add("status = 'connected'")
                        break;
                    case 'Not Installed':
                        viewInfraFilter.add("installed = false")
                        break;
                    case 'No Photos':
                        viewInfraFilter.add("photos = false")
                        break;
                    case 'Not Initialized':
                        viewInfraFilter.add("initialized = false")
                        break;
                    case 'Not Validated':
                        viewInfraFilter.add("validated = false")
                        break;
                    default:
                }
            }
            const _ = (() => {
                switch (viewType) {
                    case 'Network':
                    case 'Deployment':
                        buildCaptionForNetandDeploy();
                        break;
                    case 'Business':
                        if (columns && columns.includes('Infrastructure'))
                            buildCaptionForNetandDeploy(true);
                    default:
                }
            })();

            if (!columns) {
                if (!forAssociation)
                    addOrgName();
                switch (viewType) {
                    case 'Network':
                        viewVenueFields.add('state')
                        viewVenueCombinedFields.add('state')
                        viewVenueCombinedFields.add('totalinfras');
                        viewVenueCombinedFieldsDesc.set('totalinfras', '(ap_count+switch_count) as "totalInfras"');
                        buildOptForNet();
                        break;

                    case 'Business':
                        const _list = ['state', 'country', 'created_at']
                        _list.forEach(viewVenueFields.add, viewVenueFields);
                        _list.forEach(viewVenueCombinedFields.add, viewVenueCombinedFields);

                        viewVenueFieldsDesc.set('country', 'venue.country')
                        viewVenueCombinedFieldsDesc.set('created_at', 'created_at as "inService"');
                        break;

                    case 'Deployment':
                        viewVenueFields.add('state')
                        viewVenueCombinedFields.add('state')
                        buildTask();
                        break;
                    default:
                }

            } else {
                if (columns.includes('Organization')) {
                    addOrgName();
                }
                if (columns.includes('State')) {
                    viewVenueFields.add('state')
                    viewVenueCombinedFields.add('state');
                }
                if (columns.includes('Country')) {
                    viewVenueFields.add('country')
                    viewVenueFieldsDesc.set('country', 'venue.country')
                    viewVenueCombinedFields.add('country');
                }
                if (columns.includes('In-Service')) {
                    viewVenueFields.add('created_at')
                    viewVenueCombinedFields.add('created_at');
                    viewVenueCombinedFieldsDesc.set('created_at', 'created_at as "inService"');
                }
                if (columns.includes('Infrastructure')) {
                    viewVenueCombinedFields.add('totalinfras');
                    viewVenueCombinedFieldsDesc.set('totalinfras', '(ap_count+switch_count) as "totalInfras"');
                }
                if (columns.includes('Operations')) {
                    buildOptForNet();
                }
                if (columns?.includes('VenueAddress')) {
                    viewVenueFields.add('venue_address')
                    viewVenueCombinedFields.add('venue_address');
                    viewVenueCombinedFieldsDesc.set('venue_address', 'venue_address as "venueAddress"');
                }

                if (columns?.includes('Tasks')) {
                    buildTask();
                }
            }


            if (filter == 'All') {
                // For country filtering
                var requiredCountry: any = Util.toArray(country, false)
                if (requiredCountry?.length) {
                    viewVenueFilter.add(`venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`)
                }

                // For operation filtering
                var requiredOperations: any = Util.toArray(operations, false)
                requiredOperations = requiredOperations
                    .reduce((acc: string[], it: string) => {
                        switch (it) {
                            case 'ticket':
                                acc.push("'ticket'")
                                break;
                            case 'alarm':
                                acc.push("'alarm'")
                                break;
                            case 'firmware':
                                acc.push("'notification'")
                                break;
                        }
                        return acc;
                    }, [])
                if (requiredOperations?.length) {
                    buildOptForNet(true);
                    viewVenueHavingFilter.add(`count(alert.id) filter (where (venue.venue_id = ANY(alert.affected_venues) or venue.venue_id = alert.venue_id) and alert.alert_type in(${requiredOperations.join(',')})) > 0`)
                }

                // For state filtering
                var requiredState: any = Util.toArray(state, false)
                if (requiredState?.length) {
                    viewVenueFilter.add(`venue.state in(${requiredState.join()})`)
                }

                // For firmware version filtering
                var requiredVersion: any = Util.toArray(firmwareVersion, false)
                if (requiredVersion?.length) {
                    offsetLimitQuery = '';
                    var orgArray = orgRes?.children || [];
                    orgArray?.push(id);
                    let [venuewithVersions, infrawithVersions]: any = await Promise.all([
                        this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?firmwareVersion=${requiredVersion.join(',')}&orgs=${orgArray?.join(',')}`}),
                        forAssociation ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?firmwareVersion=${requiredVersion.join(',')}&orgs=${id}`}) : Promise.resolve({ data: null, error: null })
                    ])
                    //console.log('venues ', venuewithVersions)
                    //console.log('infras ', infrawithVersions)

                    venuewithVersions = venuewithVersions?.data ? venuewithVersions?.data : []
                    infrawithVersions = infrawithVersions?.data ? infrawithVersions?.data : []

                    if (venuewithVersions?.length == 0 && infrawithVersions?.length == 0) {
                        return []
                    }
                    if (venuewithVersions?.length)
                        viewVenueFilter.add(`venue.venue_id in(${venuewithVersions.join()})`);
                    if (infrawithVersions?.length) {
                        searchInfras = true;
                        viewInfraFilter.add(`infra_item_id in(${infrawithVersions?.join(',')})`);
                    }
                }
                status = status ? status.trim().toLowerCase() : status;
                const requiredInfraStatus: any = Util.toArray(status, false)
                if (requiredInfraStatus?.length) {
                    searchInfras = true;
                    viewInfraFilter.add(`status in(${requiredInfraStatus.map((it: string) => it == 'online' ? "'connected'" : (it == 'offline' ? "'disconnected'" : (it == '3rd party' ? "'demo'" : `'${it}'`)))})`)
                }
                //

            } else if (!forAssociation) {
                switch (filter) {
                    case 'Issues':
                        buildOptForNet(true);
                        viewVenueHavingFilter.add(`count(alert.id) filter (where alert.alert_type = 'alarm') > 0`)
                        break;
                    case 'Offline':
                        viewVenueHavingFilter
                            .add(`(count(distinct infra_item_id) filter(where real_infra = true) > 0 
                                    and 
                                    count(distinct infra_item_id) filter(where status = 'connected') = 0
                                    and
                                    count(distinct infra_item_id) filter(where status = 'disconnected') > 0)`)

                        break;
                    case 'Pending Tasks':
                        buildTask(true);
                        viewVenueHavingFilter
                            .add(`count(distinct infra_item_id) 
                                    filter(
                                            where (
                                                installed = false or photos = false or initialized = false or validated = false
                                            )
                                        ) > 0`)
                        break;
                    case 'Completed':
                        buildTask(true);
                        viewVenueHavingFilter
                            .add(`count(distinct infra_item_id) 
                                        filter(
                                                where 
                                                (installed = false or photos = false or initialized = false or validated = false)
                                            ) = 0
                                    `)

                        break;
                    case 'Design':
                        viewVenueFilter.add('state = 2')
                        break;
                    case 'Deployment':
                        viewVenueFilter.add('state = 1')
                        break;
                    case 'Live':
                        viewVenueFilter.add('state = 4')
                        break;
                    case 'Disabled':
                        viewVenueFilter.add('state = 3')
                        break;


                    default:
                }
            }


            if (forAssociation && filter != 'All') {
                searchInfras = true;
            }
            if (search) {
                const searchFilter: string[] = [];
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
                        viewVenueFilter.add(`venue.venue_id in (${venueArr?.join()})`)
                    } else {
                        var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?scheduleId=${scheduleId}`
                        let venueScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                        if (venueScheduledRes?.data?.length != 0) {
                            viewVenueFilter.add(`venue.venue_id in (${venueScheduledRes?.data?.join()})`)
                        } else if (venueScheduledRes?.data?.length == 0) {
                            return []
                        }
                    }
                } else {

                    if (search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    searchFilter.push(`name ilike '%${search}%'`)
                    viewVenueFilter.add(`(${searchFilter.join(' or')})`)
                    if (forAssociation) {
                        searchInfras = true;
                        const searchFilterInfra: string[] = [];
                        searchFilterInfra.push(`infra_display_name ilike '%${search}%'`)
                        searchFilterInfra.push(`type ilike '%${search}%'`)

                        if ('online'.includes(search)) {
                            searchFilterInfra.push(`status = 'connected'`)
                        }
                        if ('3rd party'.includes(search)) {
                            searchFilterInfra.push(`status = 'demo'`)
                        }
                        if ('offline'.includes(search)) {
                            searchFilterInfra.push(`status = 'disconnected'`)
                        }
                        if (viewInfraFields.has('mac_address')) {
                            searchFilterInfra.push(`mac_address ilike '%${search.replace(/\:/g, '')}%'`)
                        }
                        if (viewInfraFields.has('room')) {
                            searchFilterInfra.push(`room ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('country')) {
                            searchFilterInfra.push(`country ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('private_ip')) {
                            searchFilterInfra.push(`private_ip ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('public_ip')) {
                            searchFilterInfra.push(`public_ip ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('ap_profile')) {
                            searchFilterInfra.push(`ap_profile ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('switch_profile')) {
                            searchFilterInfra.push(`switch_profile ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('rf_profile')) {
                            searchFilterInfra.push(`rf_profile ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('radio_2g')) {
                            searchFilterInfra.push(`(radio_2g->>'tx_power')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_2g->>'channel')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_2g->>'channel_width')::text ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('radio_5g')) {
                            searchFilterInfra.push(`(radio_5g->>'tx_power')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_5g->>'channel')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_5g->>'channel_width')::text ilike '%${search}%'`)
                        }
                        if (viewInfraFields.has('radio_6g')) {
                            searchFilterInfra.push(`(radio_6g->>'tx_power')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_6g->>'channel')::text ilike '%${search}%'`)
                            searchFilterInfra.push(`(radio_6g->>'channel_width')::text ilike '%${search}%'`)
                        }
                        viewInfraFilter.add(`(${searchFilterInfra.join(' or ')})`)

                    }
                }
            }

            if (searchInfras) {
                buildInfrasearch();
            } else {
                if (orderBy == 'Name') { orderBy = 'lower(name)' }
                else if (orderBy == 'Organization' && (columns?.includes('Organization') || viewType == 'Network')) { orderBy = 'lower(orgname)' }
                else if (orderBy == 'State' && (columns?.includes('State') || viewType == 'Business')) { orderBy = 'state' }
                else if (orderBy == 'Country' && (columns?.includes('Country') || viewType == 'Business')) { orderBy = 'country' }
                else if (orderBy == 'In-Service' && (columns?.includes('In-Service') || viewType == 'Business')) { orderBy = 'created_at'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
                else if (orderBy == 'Infrastructure' && (columns?.includes('Infrastructure') || viewType == 'Network')) { orderBy = 'totalinfras' }
                else { orderBy = 'venue_id'; }
            }

            const orgListCTE: string = (() => {
                if (forAssociation) {
                    return `org_list as (select ${id} as org_id)`
                }
                if (orglist.length) {
                    if (viewOrgColumns.has('display_name')) {
                        return `org_list as (
                            select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                                where is_active = true and org_id in(${orglist.join(',')}) and org_type_id in(${orgTypeList}))`
                    } else {
                        return `org_list as (
                            select unnest(Array[${Array.from(orglist).join(',')}]) as org_id)`
                    }

                } else {
                    return `org_list as (
                        select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                            join (select unnest(${isMSP ? 'children' : 'array_cat(children, array[org_id])'} ) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                            on(org_id = _org_id and is_active = true) 
                            where org_type_id in(${orgTypeList}))`
                }
            })()
            const infraCTE: string = (() => {
                if (!viewInfraFields.size) {
                    return '';
                }
                return `infras as ( select ${Array.from(viewInfraFields).join(',')}
                    from "Infrastructure" infra where is_active = true ${forAssociation ? `and org_id = ${id}` : ''})`
            })()

            const optCTE: string = (() => {
                if (viewOptVenueJoin || viewVenueFields.has('notification'))
                    return `alert as ( 
                        select id, venue_id, affected_venues, alert_type from alerts where alert_status = 'open'
                    )`
                return ''
            })()

            // const quickFilteredVenue: string = (() => {
            //     if (!forAssociation || filter == 'All') {
            //         return ''
            //     }
            //     let filteredVenue: string = 'venue.is_active = true';
            //     switch (filter) {
            //         case 'Design':
            //             filteredVenue += ' and state = 2'
            //             break;
            //         case 'Deployment':
            //             filteredVenue += ' and state = 1'
            //             break;
            //         case 'Live':
            //             filteredVenue += ' and state = 4'
            //             break;
            //         case 'Disabled':
            //             filteredVenue += ' and state = 3'
            //             break;
            //     }
            //     return `quick_venues as (select venue.venue_id from "Venue" venue
            //     ${[viewOrgVenueJoin, viewInfraVenueJoin, viewOptVenueJoin].filter((it: string) => it).join('\n')}
            //     where ${filteredVenue}
            //     group by venue.venue_id
            //     ${viewVenueHavingFilter.size ? `having ${Array.from(viewVenueHavingFilter).join(' and ')}` : ''}
            //     )`
            // })()

            var offsetLimitQuery = `offset ${offset} limit ${limit}`
            var mainQuery = '';
            const cteList = [orgListCTE, infraCTE, optCTE].filter((it: string) => it)
            const joinList = [viewOrgVenueJoin, viewInfraVenueJoin, viewOptVenueJoin].filter((it: string) => it)
            const fieldsList = this.buildVenueFields(viewVenueFields, viewVenueFieldsDesc)
            let _viewVenueFields: string[] = [];
            if (!buildHierarchy) {
                if (orglist?.length) {
                    fieldsList.push('true as highlighted')
                    viewVenueCombinedFields.add('highlighted')
                }
                viewVenueFilter.add('venue_type = 1')
                mainQuery = `with 
                ${cteList.join(', \n')},
                combined_list as (
                select ${fieldsList.join(',\n')} 
                from "Venue" venue
                ${joinList.join('\n')}
                where ${Array.from(viewVenueFilter).join(' and ')}
                group by venue.venue_id
                )
                select
                ${this.buildVenueFields(viewVenueCombinedFields, viewVenueCombinedFieldsDesc).join(',\n')}
                from combined_list
                order by ${orderBy} ${order}
                ${offsetLimitQuery}
                `
            }
            else if (searchInfras) {
                const havingQuery = viewVenueHavingFilter.size ? `having ${Array.from(viewVenueHavingFilter).join(' and ')}` : '';
                viewVenueCombinedFields.add('highlighted')
                viewVenueCombinedFieldsDesc.set('venue_id', 'combined_list.venue_id as "venueId"')
                let _viewVenueFilter = Array.from(viewVenueFilter).join(' and ');
                _viewVenueFields = this.buildVenueFields(viewVenueCombinedFields, viewVenueCombinedFieldsDesc)
                infraFieldsMap.set('highlighted', 'highlighted')
                const resultFields: { venueFields: string[], infraFields: string[], returnFields: string[] } = this.buildSelector(this.extractKeys(_viewVenueFields), Array.from(infraFieldsMap.keys()), infraFieldsMap)

                if (allowedVenues?.length > 0) {
                    viewInfraFilter.add(`infras.venue_id in (${allowedVenues.join(',')})`)
                    if (forAssociation) {
                        _viewVenueFilter = `(${_viewVenueFilter} and venue.venue_id in (${allowedVenues.join(',')}))`
                    } else {
                        _viewVenueFilter = `(${_viewVenueFilter} and venue.org_id != ${id} ${!needHierarchy ? ' and venue.venue_type = 1' : ''}) or (${_viewVenueFilter} and venue.venue_id in (${allowedVenues.join(',')}))`
                    }

                }
                if (forAssociation) {
                    if (filter != 'All') {
                        _viewVenueFilter = 'venue.venue_id = -1';
                    } else {
                        if (viewVenueFilter.size == 1) {
                            _viewVenueFilter = 'venue.venue_id = -1';
                        }
                    }
                }
                // if (forAssociation && filter == 'All' && viewVenueFilter.size == 1) {
                //     _viewVenueFilter = 'venue.venue_id = -1';
                // }
                // if (forAssociation && filter != 'All') {
                //     joinVenue = `join quick_venues on infras.venue_id = quick_venues.venue_id`
                //     viewInfraFields.delete('venue_id')
                //     viewInfraFields.add('infras.venue_id')
                // }

                let _viewInfrafields = Array.from(viewInfraFields).join(', ');
                if (viewInfraOptJoin) {
                    let _infrakeys = Array.from(viewInfraFields).filter((it: string) => it != 'infra_item_id');

                    if (viewInfraFields.has('speed_test_result')) {
                        _infrakeys = _infrakeys.filter((it: string) => it != 'speed_test_result').concat([`to_jsonb(speed_test_result) as speed_test_result`])
                    }
                    if (viewInfraFields.has('radio_2g')) {
                        _infrakeys = _infrakeys.filter((it: string) => it != 'radio_2g').concat([`to_jsonb(radio_2g) as radio_2g`])
                    }
                    if (viewInfraFields.has('radio_5g')) {
                        _infrakeys = _infrakeys.filter((it: string) => it != 'radio_5g').concat([`to_jsonb(radio_5g) as radio_5g`])
                    }
                    if (viewInfraFields.has('radio_6g')) {
                        _infrakeys = _infrakeys.filter((it: string) => it != 'radio_6g').concat([`to_jsonb(radio_6g) as radio_6g`])
                    }
                    _viewInfrafields = `distinct infra_item_id, ${_infrakeys.join(',')}`
                    
                    if(orderKeyInfra.includes('lower(')){
                        let _keyname = orderKeyInfra.substring(6,orderKeyInfra.length - 1)
                        
                        _viewInfrafields += `, lower(${_keyname}) as _${_keyname} `
                        orderKeyInfra = `_${_keyname}`
                    }else if(orderKeyInfra.includes('inet(')){
                        let _keyname = orderKeyInfra.substring(5,orderKeyInfra.length - 1)
                        
                        _viewInfrafields += `, inet(${_keyname}) as _${_keyname} `
                        orderKeyInfra = `_${_keyname}`
                    }
                }
                const infraReultCTE: string = `
                infra_result as (select ${_viewInfrafields}, true as highlighted from infras 
                    ${viewInfraOptJoin}
                    ${viewInfraFilter.size ? `where ${Array.from(viewInfraFilter).join(' and ')}` : ''} 
                    order by ${orderKeyInfra} ${order} nulls last)
                `
                mainQuery = `with
                ${cteList.join(', \n')},
                ${infraReultCTE},
                result as (
                    select ${fieldsList.join(',\n')}, true as highlighted
                from "Venue" venue
                ${joinList.join('\n')}
                where (${_viewVenueFilter})
                group by venue.venue_id
                ${havingQuery}
                ),
                combine_result as (
                    select ${fieldsList.join(',\n')}, false as highlighted
                    from "Venue" venue
                    join (select distinct venue_id from infra_result) as infrare on infrare.venue_id = venue.venue_id
                    ${joinList.join('\n')}
                    where venue.venue_id not in(select venue_id from result)
                    group by venue.venue_id
                    union all
                    select result.*
                    from result
                ),
                required_venue as (
                select parent_list.venue_id
                from (
                select distinct _venue_id as venue_id from combine_result, unnest(parent_path)  _venue_id
                ) as parent_list
                left join combine_result
                on(parent_list.venue_id = combine_result.venue_id)
                where combine_result.venue_id is null
                ),
                prefix_venue_list as (
                    select ${fieldsList}
                from "Venue" venue
                ${joinList.join('\n')}
                where venue.venue_id in(select venue_id from required_venue) and venue.is_active = true
                group by venue.venue_id
                ),
                combined_list_without_sort as (
                select combine_result.*
                from combine_result
                union all
                select prefix_venue_list.*, false as highlighted
                from prefix_venue_list
                ),
                combined_list as (
                select *,coalesce(array_length(parent_path, 1),0) as len
                from combined_list_without_sort
                order by len asc, ${orderBy} ${order}
                ),
                site_list as (
                select venue_id from combined_list where len = 0
                ${offsetLimitQuery}
                ),
                venue_list as (
                select
                ${_viewVenueFields.join(',\n')}
                from combined_list
                join site_list
                on (combined_list.venue_id = site_list.venue_id or
                site_list.venue_id = combined_list.parent_path[1]
                ))
                select ${resultFields.infraFields.join(', ')} from infra_result where venue_id in (select venue_id from venue_list)
				union all
				select ${resultFields.venueFields.join(', ')} from venue_list`

            } else {
                const havingQuery = viewVenueHavingFilter.size ? `having ${Array.from(viewVenueHavingFilter).join(' and ')}` : '';
                viewVenueCombinedFields.add('highlighted')
                viewVenueCombinedFieldsDesc.set('venue_id', 'combined_list.venue_id as "venueId"')
                let _viewVenueFilter = Array.from(viewVenueFilter).join(' and ');

                if (allowedVenues?.length > 0) {
                    _viewVenueFilter = `(${_viewVenueFilter} and venue.org_id != ${id} ${!needHierarchy ? ' and venue.venue_type = 1' : ''}) or (${_viewVenueFilter} and venue.venue_id in (${allowedVenues.join(',')}))`
                }
                mainQuery = `with
                ${cteList.join(', \n')},
                result as (
                    select ${fieldsList.join(',\n')}
                from "Venue" venue
                ${joinList.join('\n')}
                where ${_viewVenueFilter}
                group by venue.venue_id
                ${havingQuery}
                ),
                required_venue as (
                select parent_list.venue_id
                from (
                select distinct _venue_id as venue_id from result, unnest(parent_path)  _venue_id
                ) as parent_list
                left join result
                on(parent_list.venue_id = result.venue_id)
                where result.venue_id is null
                ),
                prefix_venue_list as (
                    select ${fieldsList}
                from "Venue" venue
                ${joinList.join('\n')}
                where venue.venue_id in(select venue_id from required_venue) and venue.is_active = true
                group by venue.venue_id
                ),
                combined_list_without_sort as (
                select result.*, true as highlighted
                from result
                union all
                select prefix_venue_list.*, false as highlighted
                from prefix_venue_list
                ),
                combined_list as (
                select *,coalesce(array_length(parent_path, 1),0) as len
                from combined_list_without_sort
                order by len asc, ${orderBy} ${order}
                ),
                site_list as (
                select venue_id from combined_list where len = 0
                ${offsetLimitQuery}
                )
                select
                ${this.buildVenueFields(viewVenueCombinedFields, viewVenueCombinedFieldsDesc).join(',\n')}
                from combined_list
                join site_list
                on (combined_list.venue_id = site_list.venue_id or
                site_list.venue_id = combined_list.parent_path[1]
                )`
            }
            //console.log(mainQuery);
            const res = await this.DataSource.execute(mainQuery);
            let root = [] as any;
            var result = res;

            if (result?.length > 0) {
                if (searchInfras) {
                    result = result.map((it: any) => {
                        if (it.infraItemId) {
                            return Util._objectWithProperties(it, this.extractKeys(Array.from(infraFieldsMap.keys()), false))
                        } else {
                            return Util._objectWithProperties(it, this.extractKeys(_viewVenueFields, false))
                        }
                    })
                }
                var firmwareData;
                var ticketData;
                var quoteData;
                var ticket = false, firmware = false, infraFirmware = false, cost = false, quoted = false, proposals = false, traffic = false, clients = false;
                var venueIds = [] as any;
                var quoteColumns = [] as any;
                var infraArray = [] as any;
                var infraItems = [] as any;
                for (let i = 0; i < result?.length; i++) {
                    if (result[i]['infraItemId'] != null) {
                        infraArray.push(result[i]['infraItemId']);
                        infraItems.push(Util._objectWithProperties(result[i], ['macAddress', 'status', 'venueId']))
                    }
                }
                for (let i = 0; i < result?.length; i++) {
                    if (!result[i]['infraItemId']) {
                        venueIds.push(result[i]['venueId']);
                        if (forAssociation) {
                            if(infraCategory == 'AP'){
                                result[i]['leafNode'] = result[i]['apCount'] > 0 ? false : result[i]['leafNode'];
                            }else if(infraCategory == 'SWITCH'){
                                result[i]['leafNode'] = result[i]['switchCount'] > 0 ? false : result[i]['leafNode'];
                            }else{
                                result[i]['leafNode'] = result[i]['totalInfras'] > 0 ? false : result[i]['leafNode'];
                            }
                        }
                    }
                }
                if ((!columns && (viewType == 'Network' || viewType == 'Deployment')) || (columns && columns?.includes('Firmware'))) {
                    if (venueIds?.length > 0) {
                        firmware = true;
                    }
                    if (infraArray?.length > 0) {
                        infraFirmware = true;
                    }
                }
                if (this.currentUser?.level! < 3 && (viewType == 'Network' || viewType == 'Deployment')) {
                    if (venueIds?.length > 0) {
                        ticket = true;
                    }
                }
                if ((!columns && (viewType == 'Business')) || (columns && columns?.includes('Cost'))) {
                    cost = true;
                    quoteColumns.push('cost');
                }

                if ((!columns && viewType == 'Business') || (columns && columns?.includes('Proposal Count'))) {
                    proposals = true;
                    quoteColumns.push('proposal');
                    quoteColumns.push('childrenProposal');
                }

                if ((!columns && (viewType == 'Business')) || (columns && columns?.includes('Proposed'))) {
                    quoted = true;
                    quoteColumns.push('proposed');
                }
                if ((!columns && (viewType == 'Network' || viewType == 'Deployment')) || (columns && columns?.includes('Traffic'))) {
                    traffic = true;
                }
                if ((!columns && (viewType == 'Network' || viewType == 'Deployment')) || (columns && columns?.includes('Clients'))) {
                    clients = true;
                }
                let [ticketRes, firmwareRes, quoteRes, trafficRes, clientRes, trafficResInfra, clientResInfra, firmwareInfraRes]: any = await Promise.all([
                    ticket ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    firmware ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    cost || quoted || proposals ? this.apiClient.interMicroServiceCall({method: 'GET', url:`${process.env.BILLING_URL}/venues/proposal/count?venueIds=${venueIds?.join(',')}&proposalFilter=${quoteColumns?.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    traffic ? this.graphService.getTrafficForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    clients ? this.graphService.getClientsForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    infraFirmware ? this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`, data: {infraIds: infraArray}}) : Promise.resolve({ data: null, error: null }),

                ]);
                if (ticketRes && ticketRes?.error) {
                    this.error(`getVenues: Error in fetching ticket data: ${ticketRes?.error}`);
                } else if (ticketRes && ticketRes?.data) {
                    ticketData = ticketRes?.data;
                }

                if (firmwareRes && firmwareRes?.error) {
                    this.error(`getVenues: Error in fetching firmware data: ${firmwareRes?.error}`);
                } else if (firmwareRes && firmwareRes?.data) {
                    firmwareData = firmwareRes?.data;
                }
                if (firmwareInfraRes && firmwareInfraRes?.error) {
                    this.error(`getVenues: Error in fetching firmware data for Infras: ${firmwareInfraRes?.error}`);
                } else if (firmwareInfraRes && firmwareInfraRes?.data) {
                    firmwareInfraRes = firmwareInfraRes?.data;
                }
                if (quoteRes && quoteRes?.error) {
                    this.error(`getVenues: Error in fetching quotes data: ${quoteRes?.error}`);
                } else if (quoteRes && quoteRes?.data) {
                    quoteData = quoteRes?.data;
                }
                result = this.fetchData(result, { traffic, clients, cost, quoted, proposals, firmware, ticket, infraFirmware }, firmwareData, ticketData, quoteData, trafficRes, clientRes, trafficResInfra, clientResInfra, firmwareInfraRes);
            }

            if (buildHierarchy || searchInfras) {
                result = this.buildHierarchy(allowedVenues?.length > 0 ? this.addRestrictions(result, new Set(allowedVenues), id) : result, root, searchInfras);
            }

            return result;
        } catch (error: any) {
            this.error(` getVenueList: Error: `,error)
            Util.throwInternalError(error)
        }
    }
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venuelist/count')
    @tags("APIs")
    @response(200, {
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
                        online: { type: 'number' },
                        installPending: { type: 'number' },
                        initializePending: { type: 'number' },
                        photosPending: { type: 'number' },
                        validatePending: { type: 'number' },
                        //
                    }
                },
            },
        }
    }
    )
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
            description: 'List of columns with comma seperated [Operations, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks,MAC Address, Operations, UpTime, Statistics, Room, Speedtest, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G]',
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

        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Offline', 'Design', 'Deployment', 'Live', 'Disabled', 'Pending Tasks', 'Completed', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated'], default: 'All' },
        })
        filter: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(infraStatusQueryProperty) status: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(tasksQueryProperty) tasks: string,
        @param({
            name: 'forAssociation',
            in: 'query',
            description: 'For association section',
            schema: { type: 'boolean', default: false }
        })
        forAssociation: boolean,
        @param(venuestateQueryProperty) state: string,
        @param(operationsQueryProperty) operations: string,

        @param(countryQueryProperty) country: string,
        @param(orgIdsQueryProperty) orgIds: string,
    ): Promise<any | null> {
        try {
            if (forAssociation == true) {
                return await this.getInfrasCounts(id, viewType, search, filter, columns, infraCategory, infraType, status, firmwareVersion, tasks)
            }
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

            if (viewType == 'Network') {
                alarmselectQuery = `(select
                    bool_or(case
                    when alert_type = 'alarm' then true
                    else false
                    end) as alarm_status
                    )as alarm,`

                alarmjoinQuery = `left join (select venue_id,alert_type from alerts where alert_status = 'open') aler
                    on (aler.venue_id = venue.venue_id or aler.venue_id = ANY(venue.children))`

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

                operationsfilterQuery = `where (${requiredOperations.map((it: string) => ` ${it} is true `).join(' or ')})`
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
                    searchQuery = `and ( name ilike '%${search}%' ${searchOrgQuery} ${searchStateQuery})`
                }
            }

            var mainQuery = `with
                ${orglistQuery}
                ${operationsQuery}
                venuedata as(
                select
                ${operationsQuery1} ${alarmselectQuery} ${downQuery} ${businessQuery} ${deploymentQuery}
                count(venue.*) :: integer as totalvenues
                from public."Venue" venue
                ${infrajoinQuery}
                ${alarmjoinQuery}
                ${orgjoinQuery}
                where venue.is_active = true ${orgQuery} ${orgIdsListQuery} ${countryfilterQuery} ${statefilterQuery} ${versionfilterQuery} ${searchQuery} ${venueTypefilterQuery}      
                group by venue.venue_id
                order by venue.venue_id ASC
                )
                select
                ${networkQuery}
                ${businessSelectQuery}
                ${deploymentSelectQuery}
                count(*)::int as all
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
    addRestrictions = (res: any, allowedVenues: Set<number>, orgId: number) => {
        const parentSet: Set<number> = new Set(res.reduce((acc: any, it: any) => {
            if (allowedVenues.has(it.venueId)) {
                acc = acc.concat(it?.parentPath)
                it.leafNode = true;
            }
            return acc;
        }, []))
        if (!parentSet.size) {
            return res;
        }
        return res.map((it: any) => {
            if (parentSet.has(it.venueId) && !allowedVenues.has(it.venueId)) {
                it.restricted = true;
            }
            return it;
        })
    }

    buildVenueFields = (viewVenueFields: Set<string>, viewVenueFieldsDesc: Map<string, string>) => {
        return Array.from(viewVenueFields).map((it: string) => viewVenueFieldsDesc.get(it) || it);
    }
    extractKeys = (fields: string[], includeDoubleQuote: boolean = true) => {
        return fields.map((it: string) => {
            const keys = it.split('"');
            if (keys.length > 1) {
                return includeDoubleQuote ? `"${keys[1]}"` : keys[1];
            }
            return keys[0];
        })
    }
    buildSelector = (venueFields: string[], infraFields: string[], infraFieldsMap: Map<string, string>) => {
        const combineArray: string[] = Array.from(new Set([...venueFields, ...infraFields]));
        const resultFields: { venueFields: string[], infraFields: string[], returnFields: string[] } = { venueFields: [], infraFields: [], returnFields: [] }
        return combineArray.reduce((acc: any, value: string) => {
            if (venueFields.includes(value)) {
                acc.venueFields.push(value)
            } else {
                acc.venueFields.push(`null as ${value}`)
            }
            if (infraFields.includes(value)) {
                acc.infraFields.push(infraFieldsMap.get(value) || value)
            } else {
                acc.infraFields.push(`null as ${value}`)
            }
            return acc;
        }, resultFields)
    }

    getInfrasCounts = async (id: number, viewType: string, search: string, filter: string, columns: string, infraCategory: string, infraType: string, status: string, firmwareVersion: string, tasks: string) => {
        viewType = viewType ? viewType.trim() : 'Network';
        search = search ? search.trim().toLowerCase() : search;
        filter = filter ? filter.trim() : 'All';


        const validateOrg = await this.orgUtil.verifyParent(id);

        this.orgUtil.verifyVenueLevel({ sessionId: id });

        const { atOrgLevel, allowedVenues }: any = (() => {
            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {

                var venueList = this.orgUtil.allowedVenues(id);
                if (venueList.length == 0) {
                    return { atOrgLevel: false, allowedVenues: [] };
                } else {
                    return { atOrgLevel: false, allowedVenues: venueList };
                }
            } else {
                return { atOrgLevel: true, allowedVenues: [] }
            }
        })();
        if (!atOrgLevel && !allowedVenues.length) {
            return {
                all: 0,
                issues: 0,
                offline: 0,
                online: 0,
                installPending: 0,
                initializePending: 0,
                photosPending: 0,
                validatePending: 0
            };
        }
        const filterSet: Set<string> = new Set<string>();

        const viewInfraFieldsList: Set<string> = new Set(['infra_item_id', 'infra_display_name', 'venue_id', 'org_id', 'infra_category', 'status', 'type', 'infra_type_id', 'source_id']);
        const returnInfraCount: Set<string> = new Set(['count(distinct infra_item_id)::integer as all']);

        var viewInfraWhere: string = ""
        var viewInfraOptJoin: string = `left join (select id, infra_id, affected_infras from alerts where alert_status = 'open' and alert_type = 'alarm') alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`

        switch (viewType) {
            case 'Network':
            case 'Business':
                returnInfraCount.add(`count(distinct alert.infra_id) filter(where alert.id is not null)::integer as issues`)
                returnInfraCount.add(`count(distinct infra_item_id) filter(where status = 'disconnected')::integer as offline`)
                returnInfraCount.add(`count(distinct infra_item_id) filter(where status = 'connected')::integer as online`)
                break;
            case 'Deployment':
                returnInfraCount.add(`count(distinct infra_item_id) filter(where installed = false)::integer as "installPending"`)
                returnInfraCount.add(`count(distinct infra_item_id) filter(where photos = false)::integer as "photosPending"`)
                returnInfraCount.add(`count(distinct infra_item_id) filter(where initialized = false)::integer as "initializePending"`)
                returnInfraCount.add(`count(distinct infra_item_id) filter(where validated = false)::integer as "validatePending"`)
                break;
            default:
        }
        // For infra rows
        if (viewType == 'Network' && !columns) {
            viewInfraFieldsList.add('last_status_at')
            viewInfraFieldsList.add('mac_address')
        } else if (viewType == 'Business' && !columns) {

        } else if (viewType == 'Deployment' && !columns) {
            viewInfraFieldsList.add('mac_address')
            viewInfraFieldsList.add('initialized')
            viewInfraFieldsList.add('installed')
            viewInfraFieldsList.add('photos')
            viewInfraFieldsList.add('validated')
            viewInfraFieldsList.add('room')
            viewInfraFieldsList.add('country')
            viewInfraFieldsList.add('speed_test_result')
        }

        // For selected columns
        if (columns) {
            if (columns?.includes('MAC Address')) {
                viewInfraFieldsList.add('mac_address')
            }
            if (columns?.includes('UpTime')) {
                viewInfraFieldsList.add('last_status_at')
            }
            if (columns?.includes('Tasks')) {
                viewInfraFieldsList.add('initialized')
                viewInfraFieldsList.add('installed')
                viewInfraFieldsList.add('photos')
                viewInfraFieldsList.add('validated')
                viewInfraFieldsList.add('speed_test_result')
            }
            if (columns?.includes('Room')) {
                viewInfraFieldsList.add('room')
            }
            if (columns?.includes('Country')) {
                viewInfraFieldsList.add('country')
            }
            if (columns?.includes('Speedtest')) {
                viewInfraFieldsList.add('speed_test_result')
            }
            if (columns?.includes('Private IP')) {
                viewInfraFieldsList.add('private_ip')
            }
            if (columns?.includes('Public IP')) {
                viewInfraFieldsList.add('public_ip')
            }
            if (columns?.includes('AP Profile')) {
                viewInfraFieldsList.add('ap_profile')
            }
            if (columns?.includes('Switch Profile')) {
                viewInfraFieldsList.add('switch_profile')
            }
            if (columns?.includes('RF Profile')) {
                viewInfraFieldsList.add('rf_profile')
            }
            if (columns?.includes('Radio 2G')) {
                viewInfraFieldsList.add('radio_2g')
            }
            if (columns?.includes('Radio 5G')) {
                viewInfraFieldsList.add('radio_5g')
            }
            if (columns?.includes('Radio 6G')) {
                viewInfraFieldsList.add('radio_6g')
            }
        }
        if (atOrgLevel) {
            filterSet.add(`org_id = ${id}`)
        } else {
            filterSet.add(`venue_id in(${allowedVenues.join(',')})`)
        }

        filterSet.add(`is_active = true`)
        infraCategory = infraCategory ? infraCategory.trim() : infraCategory;

        if (infraCategory == 'AP') {
            filterSet.add('infra_category = 1')
        } else if (infraCategory == 'SWITCH') {
            filterSet.add('infra_category = 2')
        }
        if (filter == 'All') {
            infraType = infraType ? infraType.trim() : infraType;
            status = status ? status.trim().toLowerCase() : status;
            firmwareVersion = firmwareVersion ? firmwareVersion.trim() : firmwareVersion;
            tasks = tasks ? tasks.trim().toLowerCase() : tasks


            const requiredInfraType: any = Util.toArray(infraType)
            if (requiredInfraType?.length) {
                filterSet.add(`infra_type_id in(${requiredInfraType.join(',')})`)
            }
            const requiredInfraStatus: any = Util.toArray(status, false)
            if (requiredInfraStatus?.length) {
                filterSet.add(`status in(${requiredInfraStatus.map((it: string) => it == 'online' ? "'connected'" : (it == 'offline' ? "'disconnected'" : `'${it}'`))})`)
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?firmwareVersion=${requiredVersion.join(',')}`});
                const infrawithVersions = versionfilter?.data ? versionfilter?.data : []
                if (infrawithVersions?.length == 0) {
                    filterSet.add(`infra_item_id is null`)
                } else {
                    filterSet.add(`infra_item_id in (${infrawithVersions.join()})`)
                }
            }

            let requiredTasks: any = Util.toArray(tasks, false)
            if (requiredTasks?.length) {
                requiredTasks = requiredTasks.map((it: string) => {
                    switch (it) {
                        case 'initialized':
                        case 'installed':
                        case 'photos':
                        case 'validated':
                            return `${it} = true`;
                        case 'not initialized':
                        case 'not installed':
                        case 'no photos':
                        case 'not validated':
                            return `${it.split(" ")[1]} = false`;
                        default:
                            return '';
                    }
                }).filter((it: string) => it)
                if (requiredTasks?.length) {
                    filterSet.add(`infra_category = 1`)
                    filterSet.add(`(${requiredTasks.join(' or ')})`)
                }
            }
        }
        if (search) {
            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }
            const searchFilter: string[] = [];
            searchFilter.push(`infra_display_name ilike '%${search}%'`)
            //searchFilter.push(`status ilike '%${search}%'`)
            searchFilter.push(`type ilike '%${search}%'`)

            if ('online'.includes(search)) {
                searchFilter.push(`status = 'connected'`)
            }
            if ('3rd party'.includes(search)) {
                searchFilter.push(`status = 'demo'`)
            }
            if ('offline'.includes(search)) {
                searchFilter.push(`status = 'disconnected'`)
            }
            if (viewInfraFieldsList.has('mac_address')) {
                searchFilter.push(`mac_address ilike '%${search.replace(/\:/g, '')}%'`)
            }
            if (viewInfraFieldsList.has('room')) {
                searchFilter.push(`room ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('country')) {
                searchFilter.push(`country ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('private_ip')) {
                searchFilter.push(`private_ip ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('public_ip')) {
                searchFilter.push(`public_ip ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('ap_profile')) {
                searchFilter.push(`ap_profile ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('switch_profile')) {
                searchFilter.push(`switch_profile ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('rf_profile')) {
                searchFilter.push(`rf_profile ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('radio_2g')) {
                searchFilter.push(`(radio_2g->>'tx_power')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_2g->>'channel')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_2g->>'channel_width')::text ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('radio_5g')) {
                searchFilter.push(`(radio_5g->>'tx_power')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_5g->>'channel')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_5g->>'channel_width')::text ilike '%${search}%'`)
            }
            if (viewInfraFieldsList.has('radio_6g')) {
                searchFilter.push(`(radio_6g->>'tx_power')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_6g->>'channel')::text ilike '%${search}%'`)
                searchFilter.push(`(radio_6g->>'channel_width')::text ilike '%${search}%'`)
            }


            filterSet.add(`(${searchFilter.join(' or ')})`)

        }

        viewInfraWhere = `where ${Array.from(filterSet)?.join(' and ')}`


        const infrafilterquery: string = `select ${Array.from(returnInfraCount).join(', ')}
                             from "Infrastructure" 
                                ${viewInfraOptJoin}
                                ${viewInfraWhere}
                        `
        //console.log(infrafilterquery);
        let res = await this.DataSource.execute(infrafilterquery)
        return res[0];

    }

}
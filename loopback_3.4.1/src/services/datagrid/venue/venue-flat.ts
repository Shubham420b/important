import { AuthenticationBindings } from "@loopback/authentication";
import { injectable, BindingScope, inject } from "@loopback/core";
import { RestBindings, Request } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { BaseLogger } from "../../../logging";
import { VenueMSPGrid } from "./venue-msp";
import { VenueFieldSelector } from "./venue-field-selector";
import { VenueFunctions } from "./venue-functions";
import { APIClient, APIClientBindings } from "../../../components";

@injectable({ scope: BindingScope.TRANSIENT })
export class VenueFlatGrid extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) public apiClient: APIClient,
        @inject("services.venue-msp-grid") private venueMSPGrid: VenueMSPGrid,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject("services.venue-functions") private venueFunctions: VenueFunctions,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        super({method: req?.method || 'VenueFlatGrid', identifier:`user:${(req?.headers?.user as any)?.sub || 'VenueFlatGrid'}`, url: req?.url, os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})
    }

    async getVenueFlatList(parameters: any) {
        let { id, orgChildren, orgTypeId, columns, viewType, offset, limit, orderBy, order,
            timezoneOffset, filter, search, country, operations, state, firmwareVersion,
            orglist, allowedVenues, needHierarchy, orderVenues, rollupInfras,
            getAlarms, getSiteOnly, lat, long, venueIds, identityLevel, venueType, stateSorting, excludeZone } = parameters;

        const isMSP: boolean = orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID;
        const orgTypeList: string = orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? `${CONSTANT.LEVEL_TYPE.SHASTA.ID}, ${CONSTANT.LEVEL_TYPE.BUSINESS.ID}` : orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID ? `${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}` : `${CONSTANT.LEVEL_TYPE.BUSINESS.ID}`;
        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        const viewVenueFieldsDesc: any = {
            'venue_id': 'venue.venue_id',
            'org_id': 'venue.org_id',
            'leaf_node': 'venue.leaf_node',
            'display_name': 'min(org.display_name) as display_name',
            'onlineinfras': "count(distinct infra_item_id) filter(where status = 'connected' and enabled = true)::integer as onlineinfras",
            'totalinfras': "count(distinct infra_item_id)::integer as totalinfras",
            'offlineap': "count(distinct infra_item_id) filter(where infra_category = 1 and status = 'disconnected' and enabled = true)::integer as offlineap",
            'offlineswitch': "count(distinct infra_item_id) filter(where infra_category = 2 and status = 'disconnected' and enabled = true)::integer as offlineswitch",
            'ap_count': "count(distinct infra_item_id) filter(where infra_category = 1)::integer as ap_count",
            'switch_count': "count(distinct infra_item_id) filter(where infra_category = 2)::integer as switch_count",
            'ticket': "count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket",
            'alarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm",
            'criticalalarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 2)::integer as criticalalarm",
            'majoralarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 1)::integer as majoralarm",
            'minoralarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert_impact = 0)::integer as minoralarm",
            'criticalalarmvenues': "array_agg(distinct alert.venue_id) filter(where alert_impact = 2 and alert_type = 'alarm')::int[] as criticalalarmvenues",
            'majoralarmvenues': "array_agg(distinct alert.venue_id) filter(where alert_impact = 1 and alert_type = 'alarm')::int[] as majoralarmvenues",
            'minoralarmvenues': "array_agg(distinct alert.venue_id) filter(where alert_impact = 0 and alert_type = 'alarm')::int[] as minoralarmvenues",
            'notification': "count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification",
            'zone': `case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`,
            'pendingtasks': "(count(distinct infra_item_id) filter (where infras.installed = false)+count(distinct infra_item_id) filter (where infras.photos = false)+count(distinct infra_item_id) filter (where infras.initialized = false)+count(distinct infra_item_id) filter (where infras.validated = false))::integer as pendingtasks",
            'totaltasks': "(count(distinct infra_item_id) filter (where infras.installed is not null)+count(distinct infra_item_id) filter (where infras.photos is not null)+count(distinct infra_item_id) filter (where infras.initialized is not null)+count(distinct infra_item_id) filter (where infras.validated is not null))::integer as totaltasks",
            'state': 'venue.state',
            'country': 'venue.country',
            'created_at': 'venue.created_at',
            'createdAt': 'venue.created_at as "createdAt"',
            'venue_address': 'venue.venue_address',
            'distance': `ST_Distance(
                ST_SetSRID(ST_MakePoint(${long}, ${lat}), 4326)::geography,
                ST_SetSRID(ST_MakePoint((venue.venue_address->>'longitude')::double precision, (venue.venue_address->>'latitude')::double precision),4326)::geography
            ) as distance`,
            'uptime_reported': `coalesce(round(avg(uptime_reported::numeric) filter (where status = 'connected' and enabled = true) ,0)::double precision,0) as uptime_reported`,
            'max_uptime': `coalesce(max(uptime_reported::int) filter (where status = 'connected' and enabled = true) ,0) as max_uptime`,
            'real_infras': `bool_or(real_infra) as real_infras`,
            'exclude_billing': 'venue.exclude_billing',
            'venue_notes': 'venue.venue_notes'
        }

        const selectVenueFieldsDesc: any = {
            'venue_id': 'venue_id as "venueId"',
            'org_id': 'org_id as "orgId"',
            'name': 'name as "venueName"',
            'display_name': 'display_name as "orgName"',
            'parent_venue_id': 'parent_venue_id as "parentVenueId"',
            'venue_type': 'venue_type as "venueType"',
            'leaf_node': 'leaf_node as "leafNode"',
            'onlineinfras': 'onlineinfras as "onlineInfras"',
            'offlineap': 'offlineap as "offlineAP"',
            'offlineswitch': 'offlineswitch as "offlineSwitch"',
            'ap_count': 'ap_count as "apCount"',
            'switch_count': 'switch_count as "switchCount"',
            'totalinfras': 'totalinfras as "totalInfras"',
            'ticket': 'ticket as "optTicketCount"',
            'alarm': 'alarm as "optAlarmCount"',
            'criticalalarm': 'criticalalarm as "criticalAlarm"',
            'majoralarm': 'majoralarm as "majorAlarm"',
            'minoralarm': 'minoralarm as "minorAlarm"',
            'criticalalarmvenues': 'criticalalarmvenues as "criticalAlarmVenues"',
            'majoralarmvenues': 'majoralarmvenues as "majorAlarmVenues"',
            'minoralarmvenues': 'minoralarmvenues as "minorAlarmVenues"',
            'notification': 'notification as "optScheduleCount"',
            'pendingtasks': `pendingtasks as "pendingTasks"`,
            'totaltasks': `totaltasks as "totalTasks"`,
            'created_at': 'created_at as "inService"',
            'createdAt': '"createdAt"',
            'venue_address': 'venue_address as "venueAddress"',
            'uptime_reported': 'uptime_reported as "uptimeReported"',
            'max_uptime': 'max_uptime as "max_uptime"',
            'real_infras': 'real_infras as "realInfras"',
            'exclude_billing': 'exclude_billing as "excludeBilling"',
            'venue_notes': 'venue_notes as "venueNotes"'
        }

        const viewOrgColumns: Set<string> = new Set(['org_id', 'org_type_id', 'display_name']);
        const viewVenueFields: Set<string> = new Set(['venue_id', 'org_id', 'name', 'parent_venue_id', 'venue_type', 'leaf_node']);

        let viewOrgVenueJoin: string = `inner join org_list org on org.org_id = venue.org_id`
        let viewInfraVenueJoin: string = '';
        let viewOptVenueJoin: string = '';
        const viewInfraFields: Set<string> = new Set();

        const viewVenueFilter: Set<string> = new Set(['venue.is_active = true']);
        const viewVenueHavingFilter: Set<string> = new Set();

        //if(viewType == 'Network' || viewType == 'Deployment' || getAlarms == true) {
        if(!excludeZone) {
            viewVenueFields.add('zone');
            viewOptVenueJoin = `left join alert on
                (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`;
        }        
        //}

        const buildCaptionForNetandDeploy = (hideCaption: boolean = false) => {
            viewInfraVenueJoin = `left join infras on
                (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

            viewOptVenueJoin = `left join alert on
                (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`;

            ['infra_item_id', 'venue_id', 'org_id', 'status', 'real_infra', 'infra_category', 'enabled']
                .forEach(viewInfraFields.add, viewInfraFields);

            ['offlineap', 'offlineswitch', 'ap_count', 'switch_count']
                .forEach(viewVenueFields.add, viewVenueFields);

            if (hideCaption) {
                viewVenueFields.delete('offlineap')
                viewVenueFields.delete('offlineswitch')
                viewVenueFields.delete('ap_count')
                viewVenueFields.delete('switch_count')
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

        }
        const buildAlarms = () => {
            viewOptVenueJoin = `left join alert on
                    (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`

            const _list = ['criticalalarm', 'majoralarm', 'minoralarm', 'criticalalarmvenues', 'majoralarmvenues', 'minoralarmvenues'];
            _list.forEach(viewVenueFields.add, viewVenueFields);

        }
        const buildTask = (havingFilter: boolean = false) => {
            viewInfraVenueJoin = `left join infras on
                (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

            ['infra_item_id', 'venue_id', 'infra_category', 'initialized', 'photos', 'installed', 'validated']
                .forEach(viewInfraFields.add, viewInfraFields)
            if (havingFilter) {
                return;
            }
            const _list = ['pendingtasks', 'totaltasks']
            _list.forEach(viewVenueFields.add, viewVenueFields);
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

        if (viewType == 'Network' || viewType == 'Business' || viewType == 'Deployment') {
            viewVenueFields.add('state');
        }

        if (columns.includes('State')) {
            viewVenueFields.add('state')
        }
        if (columns.includes('Country')) {
            viewVenueFields.add('country')
        }
        if (columns.includes('In-Service')) {
            viewVenueFields.add('created_at')
        }
        if (columns.includes('CreatedAt')) {
            viewVenueFields.add('createdAt')
        }
        if (columns.includes('Infrastructure')) {
            viewVenueFields.add('onlineinfras');
            viewVenueFields.add('totalinfras');
        }
        if (columns.includes('Organization')) {
            viewVenueFields.add('display_name')
        }
        if (columns.includes('Alarms')) {
            buildAlarms();
        }
        if (columns.includes('Operations')) {
            buildOptForNet();
        }
        if (columns?.includes('VenueAddress')) {
            viewVenueFields.add('venue_address')
        }
        if (columns?.includes('Exclude Billing')) {
            viewVenueFields.add('exclude_billing')
        }
        if (columns?.includes('Tasks')) {
            buildTask();
        }
        if (columns?.includes('UpTime')) {
            viewVenueFields.add('uptime_reported');
            viewVenueFields.add('real_infras');

            viewInfraVenueJoin = `left join infras on
            (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

            ['venue_id', 'status', 'real_infra', 'enabled', 'uptime_reported']
            .forEach(viewInfraFields.add, viewInfraFields);

        }
        if (columns?.includes('MaxUptime')) {
            viewVenueFields.add('max_uptime');
            viewVenueFields.add('real_infras');

            viewInfraVenueJoin = `left join infras on
            (infras.venue_id = venue.venue_id or infras.venue_id = any(venue.children))`;

            ['venue_id', 'status', 'real_infra', 'enabled', 'uptime_reported']
            .forEach(viewInfraFields.add, viewInfraFields);

        }
        if (columns?.includes('Notes')) {
            viewVenueFields.add('venue_notes');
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
                viewVenueHavingFilter.add(`count(alert.id) filter (where
                    (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues))) 
                     and alert.alert_type in(${requiredOperations.join(',')})) > 0`)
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
                var orgArray = orgChildren || [];
                orgArray?.push(id);
                let [venuewithVersions]: any = await Promise.all([
                    this.apiClient.interMicroServiceCall({method: 'GET', url:`${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?firmwareVersion=${requiredVersion.join(',')}&orgs=${orgArray?.join(',')}`})
                ])

                venuewithVersions = venuewithVersions?.data ? venuewithVersions?.data : []

                if (venuewithVersions?.length == 0) {
                    return []
                }
                if (venuewithVersions?.length) {
                    if(offset > 0)
                        return [];
                    viewVenueFilter.add(`venue.venue_id in(${venuewithVersions.join()})`);
                }
            }

        } else {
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
                                                    initialized = false or photos = false or installed = false or validated = false
                                                )
                                            ) > 0`)
                    break;
                case 'Completed':
                    buildTask(true);
                    viewVenueHavingFilter
                        .add(`count(distinct infra_item_id) 
                                            filter(
                                                    where 
                                                    (initialized = false or photos = false or installed = false or validated = false)
                                                ) = 0
                                        `)

                    break;
                case 'Design':
                    viewVenueFilter.add('venue.state = 2')
                    break;
                case 'Deployment':
                    viewVenueFilter.add('venue.state = 1')
                    break;
                case 'Live':
                    viewVenueFilter.add('venue.state = 4')
                    break;
                case 'Disabled':
                    viewVenueFilter.add('venue.state = 3')
                    break;
                case 'Critical':
                    viewVenueHavingFilter.add(`count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0`);
                    break;
                case 'Major':
                    viewVenueHavingFilter.add(`count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0`);
                    break;
                    
                default:
            }
        } 
        
        if (venueIds) {
            var requiredVenues: any = Util.toArray(venueIds)
            if (requiredVenues?.length) {
                viewVenueFilter.add(`venue.venue_id in(${requiredVenues.join(',')})`)
            }
        }

        if (venueType) {
            viewVenueFilter.add(`venue.venue_type = ${venueType}`)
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
                    venueArr = venueIds.split(',').map(function (el: any) { return +el; });
                }
                 offsetLimitQuery = '';
                if (venueArr?.length > 0) {
                    viewVenueFilter.add(`venue.venue_id in (${venueArr?.join()})`)
                } else {
                    var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?scheduleId=${scheduleId}`
                    let venueScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                    if (venueScheduledRes?.data?.length != 0) {
                        if(offset > 0)
                            return [];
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
                if (columns?.includes('Notes')) {
                    searchFilter.push(` venue_notes ilike '%${search}%'`)
                }
                
                viewVenueFilter.add(`(${searchFilter.join(' or')})`)
            }
        }

        // Build primary sorting based on viewType, state, and stateSorting flag
        let primarySort = '';
        
        if (stateSorting === true) {
            if (viewType == 'Business') {
                primarySort = '';
            } else if (viewType == 'Deployment') {
                primarySort = 'case when state = 1 then 0 when state = 2 then 1 when state = 4 then 2 when state = 3 then 3 else 4 end, ';
            } else if (viewType == 'Network') {
                primarySort = 'case when state = 4 then 0 when state = 2 then 1 when state = 1 then 2 when state = 3 then 3 else 4 end, ';
            }
        }

        // Build secondary sorting based on orderBy parameter
        if (orderBy == 'Name') { orderBy = 'lower(name)' }
        else if (orderBy == 'State' && columns?.includes('State')) { orderBy = 'state'; }
        else if (orderBy == 'Country' && columns?.includes('Country')) { orderBy = 'country' }
        else if (orderBy == 'In-Service' && columns?.includes('In-Service')) { orderBy = 'created_at'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
        else if (orderBy == 'CreatedAt' && columns?.includes('CreatedAt')) { orderBy = '"createdAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
        else if (orderBy == 'Infrastructure' && columns?.includes('Infrastructure')) { orderBy = 'totalinfras' }
        else if (orderBy == 'Alarms' && columns?.includes('Alarms')) { orderBy = `criticalalarm ${order}, majoralarm` }
        else if (orderBy == 'UpTime' && columns?.includes('UpTime')) { orderBy = 'real_infras desc nulls last, uptime_reported'}
        else if (orderBy == 'MaxUptime' && columns?.includes('MaxUptime')) { orderBy = 'real_infras desc nulls last, max_uptime'}
        else if(orderBy == 'Distance') {
            viewVenueFields.add(`distance`)
            orderBy = `distance ${order}, lower(name)`
        } else if (orderBy == 'Firmware' && columns?.includes('Firmware')) { 
            let venueFwOrder = await this.apiClient.interMicroServiceCall({method: 'GET', url:`${process.env.FIRMWARE_URL}/firmware/version/sort?orgId=${id}&order=${order}`});
            if (venueFwOrder?.data?.length) {
                const fwOrderList = venueFwOrder.data;
                orderBy = `case when venue.venue_id = any(ARRAY[${fwOrderList}]) then 0 else 1 end,array_position(ARRAY[${fwOrderList}], venue.venue_id) nulls last`;
                order = ''
            } else {
                orderBy = 'venue_id';
            } 
        }
        else { orderBy = 'venue_id'; }
        
        // Combine primary and secondary sorting
        orderBy = primarySort + orderBy;


        const orgListCTE: string = (() => {
            if (orglist.length) {

                return `org_list as (
                            select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                                where is_active = true and org_id in(${orglist.join(',')}) and org_type_id in(${orgTypeList}))`

            } else {
                return `org_list as (
                        select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                            join (select unnest(${isMSP ? 'children' : 'array_cat(children, array[org_id])'} ) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                            on(org_id = _org_id and is_active = true) 
                            where org_type_id in(${orgTypeList}) and is_active = true)`
            }
        })()
        const infraCTE: string = (() => {
            if (!viewInfraFields.size) {
                return '';
            }
            return `infras as ( select ${Array.from(viewInfraFields).join(',')}
                        from "Infrastructure" infra where is_active = true )`
        })()

        const optCTE: string = (() => {
            if (viewOptVenueJoin || viewVenueFields.has('notification'))
                return `alert as ( 
                            select id, venue_id, org_id, affected_venues, alert_type, alert_impact from alerts where alert_status = 'open' and org_id in (select org_id from org_list)
                        )`
            return ''
        })()

        //used for listing venues in create ticket section
        if (rollupInfras == false) {
            viewInfraVenueJoin = `left join infras on
            (infras.venue_id = venue.venue_id)`;
        }

        // for map view
        if(getAlarms == true || getSiteOnly == true) {
            viewVenueFilter.add(`venue.venue_type = 1`);
        }
        
        // for alarm dashboard map view
        if (getAlarms == true) {
            if (orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                viewVenueFilter.add(`venue.org_id != ${id}`);
            }
        }

        var mainQuery = '';
        const cteList = [orgListCTE, infraCTE, optCTE].filter((it: string) => it)
        const joinList = [viewOrgVenueJoin, viewInfraVenueJoin, viewOptVenueJoin].filter((it: string) => it)

        const viewVenueFieldsArr = this.venueFieldSelector.buildFields(viewVenueFields, viewVenueFieldsDesc)

        // Remove distance calculation in final selected fields
        viewVenueFields.delete('distance')
        
        const selectVenueFieldsArr: string[] = this.venueFieldSelector.buildFields(viewVenueFields, selectVenueFieldsDesc)

        const havingQuery = viewVenueHavingFilter.size ? `having ${Array.from(viewVenueHavingFilter).join(' and ')}` : '';
        let _viewVenueFilter = Array.from(viewVenueFilter).join(' and ');

        if (allowedVenues?.length > 0) {
            _viewVenueFilter = `(${_viewVenueFilter} and venue.org_id != ${id} ${!needHierarchy ? ' and venue.venue_type = 1' : ''}) or (${_viewVenueFilter} and venue.venue_id in (${allowedVenues.join(',')}))`
        }

        //viewVenueFilter.add('venue_type = 1')

        var orderQuery = `order by ${orderBy} ${order}`;
        var orderVenuesQuery = ``;

        if (orderVenues) {
            var venueOrderList: any = Util.toArray(orderVenues)
            if (venueOrderList?.length) {
                orderQuery = `order by 
                    case when venue.venue_id in (${venueOrderList.join(',')}) then 0 else 1 end,
                    ${orderBy} ${order}`

                orderVenuesQuery = `or venue.venue_id in (${venueOrderList.join(',')})`
            }
        }

        mainQuery = `with 
                ${cteList.join(', \n')},
                venue_result as (select ${viewVenueFieldsArr.join(',\n')} 
                from "Venue" venue
                ${joinList.join('\n')}
                where ${_viewVenueFilter}
                group by venue.venue_id
                ${havingQuery}
                ${orderQuery}
                ${offsetLimitQuery})
                select ${selectVenueFieldsArr.join(',\n')} from venue_result`

        console.log(mainQuery);

        const res = await this.DataSource.execute(mainQuery);

        var result = await this.venueFunctions.buildResultData(res, columns, viewType, timezoneOffset, selectVenueFieldsArr, [],identityLevel, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false);

        return result;

    }


}
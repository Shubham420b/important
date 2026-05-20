import { AuthenticationBindings } from "@loopback/authentication";
import { injectable, BindingScope, inject } from "@loopback/core";
import { RestBindings, Request } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { venueStateMapping } from "../../../global";
import { BaseLogger } from "../../../logging";
import { GraphService } from "../../graph.service";
import { VenueFieldSelector } from "./venue-field-selector";
import { APIClient, APIClientBindings } from "../../../components";
import moment from "moment";

@injectable({ scope: BindingScope.TRANSIENT })
export class VenueFunctions extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) public apiClient: APIClient,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject("services.graph-service") private graphService: GraphService,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        super({method: req?.method || 'VenueFunctions', identifier:`user:${(req?.headers?.user as any)?.sub || 'VenueFunctions'}`, url: req?.url, os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})
    }

    async getPrepaidByVenue(venueIds:number[], columns: string[] = []) { 
      if (venueIds.length === 0) return {};
      if(columns.length === 0) return {};

      const url = `${process.env.BILLING_URL}/venues/prepaid-subscriptions/count?venueIds=${venueIds.join(',')}&columns=${encodeURIComponent(columns.join(','))}`;
      const res: any = await this.apiClient.interMicroServiceCall({
        method: "GET",
        url,
      });
      if (!res?.data || !Array.isArray(res.data) || res.data.length === 0) return {};
      const usageMap: { [venueId: number]: any } = {};
      

      if(columns.includes('Prepaid Usage')){

      // Transform array to map by venueId
      let filteredVenueIdArr:any
      const prepaidMap: { [venueId: number]: any } = {};
   res.data.forEach((item: any) => {
     if (item.venueId != null) {
    prepaidMap[item.venueId] = item;
      }
     });

   
      const prepaidVenueIds = Object.keys(prepaidMap)
      .map((key) => parseInt(key))
      .filter((id) => !isNaN(id));

    filteredVenueIdArr = venueIds.filter((id) => prepaidVenueIds.includes(id));
    if (filteredVenueIdArr.length === 0) return {};

    const venueQuantities: { [venueId: number]: { [skuType: string]: number } } =
      filteredVenueIdArr.reduce((acc: { [x: string]: any; }, venueId: any) => {
        const subscriptions = prepaidMap[venueId]?.subscriptions || [];
        acc[venueId] = subscriptions.reduce((skuAcc: any, item: any) => {
          const skuType = item.type;
          const totalQuantity = item.monthly + item.oneYear + item.threeYear + item.fiveYear;
          skuAcc[skuType] = totalQuantity;
          return skuAcc;
        }, {});
        return acc;
      }, {});

      const query = `
        WITH
        venue_cte AS (
          SELECT unnest(array_append(v.children, v.venue_id)) AS venue_id,v.site_id
          FROM "Venue" v
          WHERE v.venue_id = ANY(ARRAY[${filteredVenueIdArr}]) AND v.is_active = true
        ),
        infra_data AS (
            SELECT
              v.site_id,
              it.sku_name,
              COUNT(ii.infra_item_id) AS infra_count  -- Count here
            FROM "Infrastructure" ii
            JOIN "InfraType" it ON ii.infra_type_id = it.infra_type_id
            JOIN venue_cte v ON ii.venue_id = v.venue_id
            WHERE ii.status NOT IN ('demo')
            AND ii.enabled = true
            AND ii.is_active = true
            GROUP BY v.site_id, it.sku_name  -- Group here
          )
          SELECT
          id.site_id,
          SUM(LEAST(id.infra_count, ($1::jsonb -> id.site_id::text -> id.sku_name::text):: integer))::integer AS total_prepaid_usage
        FROM infra_data id
        GROUP BY id.site_id;
  `;
      const result: any = await this.DataSource.execute(query, [
        JSON.stringify(venueQuantities),
      ]); 
      result.forEach(
        (row: { site_id: number; total_prepaid_usage: number }) => {
            const venueKey:any = String(row.site_id);
          usageMap[row.site_id] = {
            prepaidUsage: row.total_prepaid_usage,
            totalPrepaid: prepaidMap[venueKey]?.totalPrepaid || 0,
     
          }
        }
      );
      venueIds.forEach((venueId) => {
        const venueKey:any = String(venueId);
        if (!usageMap[venueId]) {
          usageMap[venueId] = {
            prepaidUsage: 0,
            totalPrepaid: prepaidMap[venueKey]?.totalPrepaid || 0,
          };
        }
      });
    }

    if(columns.includes('Billing Status')){

    const modified_data: {venueId: number, totalPrepaid: number, prepaidAvailableTill: string}[] = Array.from((res.data || []).reduce((acc: any, item: any) => {
        if(acc.has(item.venueId)){
          const existingItem = acc.get(item.venueId);
          acc.set(item.venueId, {venueId: item.venueId, totalPrepaid: existingItem.totalPrepaid + item.totalPrepaid, prepaidAvailableTill: moment(item.prepaidAvailableTill).isBefore(moment(existingItem.prepaidAvailableTill)) ? item.prepaidAvailableTill : existingItem.prepaidAvailableTill});
        }else{
          acc.set(item.venueId, {venueId: item.venueId, totalPrepaid: item.totalPrepaid, prepaidAvailableTill: item.prepaidAvailableTill});
        }
        return acc;
    }, new Map()).values());
     const venueIdsWithPrepaid = modified_data
    .filter((v: any) => v.prepaidAvailableTill)
    .map((v: any) => v.venueId);


    if (venueIdsWithPrepaid.length === 0) return usageMap;


        const query = `
    WITH venue_cte AS (
      SELECT unnest(array_append(v.children, v.venue_id)) AS venue_id
      FROM "Venue" v
      WHERE v.venue_id = ANY(ARRAY[${venueIdsWithPrepaid}]) AND v.is_active = true
    ),
    infra_data AS (
      SELECT
        av.venue_id,
        COUNT(ii.infra_item_id) AS infra_count
      FROM "Infrastructure" ii
      JOIN venue_cte av ON ii.venue_id = av.venue_id
      WHERE ii.status NOT IN ('demo')
        AND ii.enabled = true
        AND ii.is_active = true
      GROUP BY av.venue_id
    )
    SELECT * FROM infra_data;
  `;
  const infraResult: any = await this.DataSource.execute(query);

  // Build map of currentMonthRequired per venue
  const requiredMap: { [venueId: number]: number } = {};
  for (const row of infraResult) {
    requiredMap[row.venue_id] = row.infra_count;
  }
  for (const row of modified_data) {
    const venueId = row.venueId;
    const totalPrepaid = row.totalPrepaid ?? 0;
    const prepaidAvailableTill = moment(row.prepaidAvailableTill)
    const currentMonthRequired = requiredMap[venueId] ?? 0;

    let status = 'ok';
    if (!prepaidAvailableTill || totalPrepaid === 0) {
      status = 'no_prepaid';
    } else if (totalPrepaid < currentMonthRequired) {
      status = 'critical';
    } else if (moment(prepaidAvailableTill).diff(moment().startOf('day'), 'days') < 90) {
      status = 'warning';
    }

    if (!usageMap[venueId]) usageMap[venueId] = {};
    usageMap[venueId].billingStatus = {
      prepaidAvailableTill: prepaidAvailableTill?.toISOString() || null,
      status
    };
  }
    }
      return usageMap;
    }

    async buildVenueFields(params: any) {
        let { id, columns, viewType, filter, country, operations,
            firmwareVersion, state, orglist, search, offset, limit,
            orderBy, order, isMSP, orgTypeList, orgChildren, rollupInfras,
            getAlarms, orgTypeId, level, getSiteOnly, venueType, stateSorting } = params;

        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        const viewOrgFieldsDesc: object = {
            'org_id': 'org.org_id',
            'org_type_id': 'min(org.org_type_id) as org_type_id',
            'display_name': 'min(org.display_name) as display_name',
            'leaf_node': 'org.leaf_node',
            'parent_path': 'min(org.org_path) as org_path',
            'address': 'org.address as address'
        }

        const selectOrgFieldsDesc: object = {
            'org_id': 'org_id as "orgId"',
            'org_type_id': 'org_type_id as "orgTypeId"',
            'display_name': 'display_name as "orgName"',
            'leaf_node': 'false as "leafNode"',
            'parent_path': 'org_path as "parentPath"',
            'address': 'address as "orgAddress"'
        }

        const selectInfraFieldsDesc: object = {
            'venue_id': 'venue.venue_id',
            'offlineap': 'SUM(i.offlineap)::integer AS offlineap',
            'offlineswitch': 'SUM(i.offlineswitch)::integer AS offlineswitch',
            'ap_count': 'SUM(i.ap_count)::integer AS ap_count',
            'switch_count': 'SUM(i.switch_count)::integer AS switch_count',
            'onlineinfras': 'SUM(i.onlineinfras)::integer AS onlineinfras',
            'totalinfras': 'SUM(i.totalinfras)::integer AS totalinfras',
            'pendingtasks': 'SUM(i.pendingtasks)::integer AS pendingtasks',
            'totaltasks': 'SUM(i.totaltasks)::integer AS totaltasks',
            'real_infras': 'BOOL_OR(i.real_infras) AS real_infras',
            'uptime_reported': 'COALESCE(ROUND(AVG(i.uptime_reported)),0)::double precision AS uptime_reported',
            'max_uptime': 'MAX(i.max_uptime) AS max_uptime'
        }

        const infraFieldsDesc: object = {
            'onlineinfras': "count(*) filter(where status = 'connected' and enabled = true)::integer as onlineinfras",
            'totalinfras': "count(*)::integer as totalinfras",
            'offlineap': "count(*) filter(where infra_category = 1 and status = 'disconnected' and enabled = true)::integer as offlineap",
            'offlineswitch': "count(*) filter(where infra_category = 2 and status = 'disconnected' and enabled = true)::integer as offlineswitch",
            'ap_count': "count(*) filter(where infra_category = 1)::integer as ap_count",
            'switch_count': "count(*) filter(where infra_category = 2)::integer as switch_count",
            'pendingtasks': "(count(*) filter (where infras.installed = false)+count(*) filter (where infras.photos = false)+count(*) filter (where infras.initialized = false)+count(*) filter (where infras.validated = false))::integer as pendingtasks",
            'totaltasks': "(count(*) filter (where infras.installed is not null)+count(*) filter (where infras.photos is not null)+count(*) filter (where infras.initialized is not null)+count(*) filter (where infras.validated is not null))::integer as totaltasks",
            'uptime_reported': `coalesce(round(avg(uptime_reported::numeric) filter (where status = 'connected' and enabled = true) ,0)::double precision,0) as uptime_reported`,
            'max_uptime': `coalesce(max(uptime_reported::int) filter (where status = 'connected' and enabled = true) ,0) as max_uptime`,
            'real_infras': `bool_or(real_infra) as real_infras`,
        }

        const alertFieldsDesc: object = {
            'ticket': "count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket",
            'alarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm",
            'criticalalarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert.alert_impact = 2)::integer as criticalalarm",
            'majoralarm': "count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert.alert_impact = 1)::integer as majoralarm",
            'notification': "count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification",
            'zone': `case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`,
        }

        const viewVenueFieldsDesc: any = {
            'venue_id': 'venue.venue_id',
            'org_id': 'venue.org_id',
            'parent_path': 'venue.parent_path as parent_path',
            'org_path': 'org.org_path as org_path',
            //'display_name': 'min(org.display_name) as orgname',
            'leaf_node': 'venue.leaf_node',
            'onlineinfras': "coalesce(infra.onlineinfras, 0) as onlineinfras",
            'totalinfras': "coalesce(infra.totalinfras, 0) as totalinfras",
            'offlineap': "coalesce(infra.offlineap, 0) as offlineap",
            'offlineswitch': "coalesce(infra.offlineswitch, 0) as offlineswitch",
            'ap_count': "coalesce(infra.ap_count, 0) as ap_count",
            'switch_count': "coalesce(infra.switch_count, 0) as switch_count",
            'ticket': "coalesce(aler.ticket, 0) as ticket",
            'alarm': "coalesce(aler.alarm, 0) as alarm",
            'notification': "coalesce(aler.notification, 0) as notification",
            'zone': `coalesce(aler.zone, '${CONSTANT.ALARM_ZONE.GREEN_ZONE}') as zone`,
            'pendingtasks': "coalesce(infra.pendingtasks, 0) as pendingtasks",
            'totaltasks': "coalesce(infra.totaltasks, 0) as totaltasks",
            'state': 'venue.state',
            'country': 'venue.country',
            'created_at': 'venue.created_at',
            'createdAt': 'venue.created_at as "createdAt"',
            'venue_address': 'venue.venue_address',
            'uptime_reported': `coalesce(infra.uptime_reported, 0) as uptime_reported`,
            'max_uptime': `coalesce(infra.max_uptime, 0) as max_uptime`,
            'real_infras': `infra.real_infras`,
            'exclude_billing': 'venue.exclude_billing',
            'venue_notes': 'venue.venue_notes'
        }

        const selectVenueFieldsDesc: any = {
            'venue_id': 'combined_list.venue_id as "venueId"',
            'org_id': 'combined_list.org_id as "orgId"',
            'name': 'name as "venueName"',
            'parent_venue_id': 'parent_venue_id as "parentVenueId"',
            'parent_path': 'combined_list.parent_path as "parentPath"',
            'org_path': 'combined_list.org_path as "orgPath"',
            // 'display_name': 'orgname as "orgName"',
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

        var stateSortingClause = '';
        const viewOrgColumns: Set<string> = new Set(['org_id', 'org_type_id', 'display_name', 'children', 'leaf_node', 'parent_org_id']);
        const viewVenueFields: Set<string> = new Set(['venue_id', 'org_id', 'name', 'parent_venue_id', 'parent_path', 'venue_type', 'leaf_node']);
        const viewOrgFields: Set<string> = new Set(['org_id', 'org_type_id', 'display_name', 'leaf_node']);
        const selectVenueViewFields: Set<string> = new Set([...viewVenueFields, 'children', 'is_active']);

        if (orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID || orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            viewVenueFields.add('org_path');
        }

        viewOrgColumns.add('parent_path as org_path')
        viewOrgFields.add('parent_path');

        let viewOrgVenueJoin: string = `inner join org_list org on org.org_id = venue.org_id`
        let viewInfraVenueJoin: string = '';
        let viewOptVenueJoin: string = '';
        const viewInfraFields: Set<string> = new Set(['venue_id']);
        const viewAlertFields: Set<string> = new Set(['venue.venue_id']);

        const viewVenueFilter: Set<string> = new Set(['venue.is_active = true']);

        if (viewType == 'Network' || viewType == 'Deployment' || getAlarms == true || columns?.includes('Operations')) {
            viewVenueFields.add(`zone`);
            viewAlertFields.add('zone');
            viewOptVenueJoin = `left join alert aler on aler.venue_id = venue.venue_id`;
        }

        const buildCaptionForNetandDeploy = (hideCaption: boolean = false) => {
            viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;

            viewOptVenueJoin = `left join alert aler on aler.venue_id = venue.venue_id`;

            ['offlineap', 'offlineswitch', 'ap_count', 'switch_count']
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
            viewOptVenueJoin = `left join alert aler on aler.venue_id = venue.venue_id`;
            
            ['ticket', 'alarm', 'criticalalarm', 'majoralarm', 'notification', 'zone']
                .forEach(viewAlertFields.add, viewAlertFields);

            if (havingFilter) {
                return;
            }
            const _list = ['ticket', 'alarm', 'notification'];
            _list.forEach(viewVenueFields.add, viewVenueFields);

        }
        const buildTask = (havingFilter: boolean = false) => {
            viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;

            ['pendingtasks', 'totaltasks']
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

        // Apply primary sorting based on viewType and stateSorting flag
        if (stateSorting === true) {
            if (viewType == 'Business') {
                stateSortingClause = '';
            } else if (viewType == 'Deployment') {
                viewVenueFields.add('state'); 
                selectVenueViewFields.add('state');
                stateSortingClause = `case when state = 1 then 0 when state = 2 then 1 when state = 4 then 2 when state = 3 then 3 else 4 end`;
            } else if (viewType == 'Network') {
                viewVenueFields.add('state'); 
                selectVenueViewFields.add('state');
                stateSortingClause = `case when state = 4 then 0 when state = 2 then 1 when state = 1 then 2 when state = 3 then 3 else 4 end`;
            }
        } else {
            stateSortingClause = '';
        }

        if (columns.includes('State')) {
            viewVenueFields.add('state')
            selectVenueViewFields.add('state');
        }
        if (columns.includes('Country')) {
            viewVenueFields.add('country')
            selectVenueViewFields.add('country');
        }
        // if (columns.includes('Organization')) {
        //     viewVenueFields.add('display_name')
        // }
        if (columns.includes('In-Service')) {
            viewVenueFields.add('created_at')
            selectVenueViewFields.add('created_at');
        }
        if (columns.includes('CreatedAt')) {
            viewVenueFields.add('createdAt')
            selectVenueViewFields.add('created_at');
        }
        if (columns.includes('Infrastructure')) {
            viewVenueFields.add('onlineinfras');
            viewVenueFields.add('totalinfras');
            viewInfraFields.add('onlineinfras');
            viewInfraFields.add('totalinfras');
        }
        if (columns.includes('Operations')) {
            buildOptForNet();
        }
        if (columns?.includes('VenueAddress')) {
            viewVenueFields.add('venue_address')
            viewOrgColumns.add('address')
            viewOrgFields.add('address')
            selectVenueViewFields.add('venue_address')
        }
        if (columns?.includes('Exclude Billing')) {
            viewVenueFields.add('exclude_billing');
            selectVenueViewFields.add('exclude_billing');
        }
        if (columns?.includes('Tasks')) {
            buildTask();
        }
        if (columns?.includes('UpTime')) {
            viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;

            viewVenueFields.add('uptime_reported');
            viewVenueFields.add('real_infras');

            ['real_infras', 'uptime_reported']
                .forEach(viewInfraFields.add, viewInfraFields);
        }
        if (columns?.includes('MaxUptime')) {
            viewVenueFields.add('max_uptime');
            viewVenueFields.add('real_infras');
            viewInfraFields.add('max_uptime');
            viewInfraFields.add('real_infras');

            viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;

            ['real_infras', 'uptime_reported']
            .forEach(viewInfraFields.add, viewInfraFields);

        }
        if (columns?.includes('Notes')) {
            viewVenueFields.add('venue_notes');
            selectVenueViewFields.add('venue_notes');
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
                const opMap: { [key: string]: string } = {
                    "'alarm'": "aler.alarm",
                    "'ticket'": "aler.ticket",
                    "'notification'": "aler.notification"
                };
                const conditions = requiredOperations
                    .map((op: string) => opMap[op])
                    .filter(Boolean)
                    .map((field: string) => `coalesce(${field},0) > 0`);
                if (conditions.length) {
                    viewVenueFilter.add(`(${conditions.join(' or ')})`);
                }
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
                    viewVenueFilter.add(`coalesce(aler.alarm, 0) > 0`)
                    break;
                case 'Offline':
                    viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;
                    viewInfraFields.add('real_infras');
                    viewVenueFields.add('real_infras');
                    viewVenueFilter
                        .add(`(infra.real_infras = true and coalesce(infra.onlineinfras, 0) = 0 and (coalesce(infra.offlineap, 0) + coalesce(infra.offlineswitch, 0)) > 0)`)

                    break;
                case 'Pending Tasks':
                    buildTask(true);
                    viewVenueFilter
                        .add(`coalesce(infra.pendingtasks, 0) > 0`)
                    break;
                case 'Completed':
                    buildTask(true);
                    viewVenueFilter
                        .add(`coalesce(infra.pendingtasks, 0) = 0`)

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
                    buildOptForNet(true);
                    viewVenueFilter.add(`coalesce(aler.criticalalarm,0) > 0`);
                    break;
                case 'Major':
                    buildOptForNet(true);
                    viewVenueFilter.add(`coalesce(aler.majoralarm,0) > 0`);
                    break;

                default:
            }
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

        if (orderBy == 'Name') { orderBy = 'lower(name)' }
        else if (orderBy == 'State' && columns?.includes('State')) { orderBy = 'state'; stateSorting = ''; }
        else if (orderBy == 'Country' && columns?.includes('Country')) { orderBy = 'country' }
        else if (orderBy == 'In-Service' && columns?.includes('In-Service')) { orderBy = 'created_at'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
        else if (orderBy == 'CreatedAt' && columns?.includes('CreatedAt')) { orderBy = '"createdAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
        else if (orderBy == 'Infrastructure' && columns?.includes('Infrastructure')) { orderBy = 'totalinfras' }
        else if (orderBy == 'UpTime' && columns?.includes('UpTime')) { orderBy = 'real_infras desc nulls last, uptime_reported'}
        else if (orderBy == 'MaxUptime' && columns?.includes('MaxUptime')) { orderBy = 'real_infras desc nulls last, max_uptime'}
        else if (orderBy == 'Firmware' && columns?.includes('Firmware')) { 
            let venueFwOrder = await this.apiClient.interMicroServiceCall({method: 'GET', url:`${process.env.FIRMWARE_URL}/firmware/version/sort?orgId=${id}&order=${order}`});
            if (venueFwOrder?.data?.length) {
                const fwOrderList = venueFwOrder.data;
                orderBy = `case when venue_id = any(ARRAY[${fwOrderList}]) then 0 else 1 end,array_position(ARRAY[${fwOrderList}], venue_id) nulls last`;
                order = ''
            } else {
                orderBy = 'venue_id';
            } 
        }
        else { orderBy = 'venue_id'; }

        const orgListCTE: string = (() => {
            if (orglist.length) {
                // if (isMSP) {
                //     return `org_list as (
                //             select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                //                 where is_active = true and org_id in(${orglist.join(',')}) and org_type_id in(${orgTypeList}))`
                // } else {
                return `org_list as (
                        select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                            where is_active = true and (org_id in(${orglist.join(',')}) or org_id in ( select unnest(parent_path) from "Organization" where is_active = true and org_id in (${orglist.join(',')}))) and org_type_id in(${orgTypeList})),
                            org_lookup_expanded AS (
                                SELECT org_id, org_id AS target_org_id FROM org_list
                                UNION ALL
                                SELECT org_id, unnest(children) AS target_org_id FROM org_list
                            )`
                // }
            } else {
                return `org_list as (
                        select ${Array.from(viewOrgColumns).join(',')}  from "Organization"
                            join (select unnest(${isMSP ? 'children' : 'array_cat(children, array[org_id])'} ) as _org_id from "Organization" where org_id = ${id} and is_active = true) org
                            on(org_id = _org_id and is_active = true) 
                            where org_type_id in(${orgTypeList})),
                        org_lookup_expanded AS (
                            SELECT org_id, org_id AS target_org_id FROM org_list
                            UNION ALL
                            SELECT org_id, unnest(children) AS target_org_id FROM org_list
                        )`
            }
        })()
        const infraCTE: string = (() => {
            if (!viewInfraFields.size) {
                return '';
            }
            // Build the select fields by mapping viewInfraFields to infraFieldsDesc if present, else use the field as is
            const selectInfFields = Array.from(viewInfraFields).map(field => 
                (infraFieldsDesc as any)[field] ? (infraFieldsDesc as any)[field] : field
            );

            const selectInfAggFields = Array.from(viewInfraFields)
                .map(field => (selectInfraFieldsDesc as any)[field])
                .filter(Boolean);

            return `infra_base AS (
            SELECT
                venue_id, infra_item_id, infra_category, status, enabled,
                installed, photos, initialized, validated, real_infra, uptime_reported
            FROM "Infrastructure"
            WHERE is_active = true
            ),
            infra_agg AS (
                SELECT ${selectInfFields.join(',')}
                FROM infra_base infras
                GROUP BY venue_id
            ),
            infras AS (
            SELECT ${selectInfAggFields.join(',')}  
            FROM venue_lookup venue
            JOIN infra_agg i
            ON i.venue_id = venue.target_venue_id
            GROUP BY venue.venue_id
            )`
        })()

        const optCTE: string = (() => {
              // Build the select fields by mapping viewInfraFields to infraFieldsDesc if present, else use the field as is
            const selectAlerFields = Array.from(viewAlertFields).map(field => 
                (alertFieldsDesc as any)[field] ? (alertFieldsDesc as any)[field] : field
            );
            if (viewOptVenueJoin || viewVenueFields.has('notification'))
                return `alert_base AS (
                SELECT
                    a.id,
                    a.alert_type,
                    a.alert_impact,
                    vl.target_venue_id
                FROM alerts a
                JOIN venue_lookup vl
                ON vl.target_venue_id = a.venue_id
                WHERE a.alert_status = 'open'
                UNION ALL
                SELECT
                    a.id,
                    a.alert_type,
                    a.alert_impact,
                    av.target_venue_id
                FROM alerts a
                CROSS JOIN LATERAL unnest(a.affected_venues) AS av(target_venue_id)
                JOIN venue_lookup vl
                ON vl.target_venue_id = av.target_venue_id
                WHERE a.alert_status = 'open'
            ),
            alert as ( select  ${selectAlerFields.join(',')} 
            FROM venue_lookup venue
            JOIN alert_base alert
            ON alert.target_venue_id = venue.target_venue_id
            GROUP BY venue.venue_id
            )`
            return ''
        })()

        const venueFilteredCTE: string = (() => {
            return `venue_filtered as ( select 
            ${Array.from(selectVenueViewFields).join(',')}
            FROM "Venue"
            WHERE is_active = true
            AND org_id IN (SELECT org_id FROM org_list)
            ),
            venue_lookup as (
            SELECT venue_id, venue_id AS target_venue_id FROM venue_filtered
            UNION ALL
            SELECT venue_id, unnest(children) AS target_venue_id FROM venue_filtered
            WHERE children IS NOT NULL AND array_length(children, 1) > 0)
            `
        })()

        //used for listing venues in create ticket section
        if (rollupInfras == false) {
         viewInfraVenueJoin = `left join infras infra on infra.venue_id = venue.venue_id`;
        }

        // for map view
        if (getAlarms == true || getSiteOnly == true) {
            viewVenueFilter.add(`venue.venue_type = 1`);
        }

        if (venueType) {
            viewVenueFilter.add(`venue.venue_type = ${venueType}`);
        }

        return {
            orgListCTE, infraCTE, optCTE, venueFilteredCTE, viewInfraVenueJoin, viewOptVenueJoin, viewOrgVenueJoin,
            viewVenueFields, viewVenueFieldsDesc, selectVenueFieldsDesc, viewOrgFields, viewOrgFieldsDesc,
            selectOrgFieldsDesc, viewOrgColumns, viewVenueFilter, offsetLimitQuery, orderBy, order, stateSorting: stateSortingClause
        }
    }

    async buildResultData(result: any, columns: any, viewType: any, timezoneOffset: any, selectVenueFieldsArr: any, selectOrgFieldsArr: any, identityLevel: number, isShastaAdmin: boolean) {
        if (result?.length > 0) {
            result = result.map((it: any) => {
                if (it.venueId) {
                    return Util._objectWithProperties(it, this.venueFieldSelector.transformKeysArr(selectVenueFieldsArr, false))
                } else {
                    return Util._objectWithProperties(it, this.venueFieldSelector.transformKeysArr(selectOrgFieldsArr, false))
                }
            })

            var firmwareData;
            var ticketData;
            var quoteData;
            var prepaidUsageData;
            var ticket = false, firmware = false, cost = false, quoted = false, proposals = false, traffic = false, clients = false, connectivity = false, billingStatus = false, prepaidUsage = false, rebootTrend = false, peakTemperature = false, clientsCount = false;
            var venueIds = [] as any;
            var quoteColumns = [] as any;

            let startDate = ''
            let endDate = ''
            let startDateReboot = ''
            let endDateReboot = ''

            for (let i = 0; i < result?.length; i++) {
                if (result[i]['venueId'] != null) {
                    venueIds.push(result[i]['venueId']);
                }
            }
            if (columns?.includes('Firmware')) {
                if (venueIds?.length > 0) {
                    firmware = true;
                }
            }
            if (identityLevel < 3 && (viewType == 'Network' || viewType == 'Deployment')) {
                if (venueIds?.length > 0) {
                    ticket = true;
                }
            }
            if (columns?.includes('Cost')) {
                cost = true;
                quoteColumns.push('cost');
            }

            if (columns?.includes('Proposal Count')) {
                proposals = true;
                quoteColumns.push('proposal');
                quoteColumns.push('childrenProposal');
            }

            if (columns?.includes('Proposed')) {
                quoted = true;
                quoteColumns.push('proposed');
            }
            if (columns?.includes('Traffic')) {
                traffic = true;
            }
            if (columns?.includes('Clients')) {
                clients = true;
            }
            if (columns?.includes('Connectivity')) {
                connectivity = true;

                let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7)
                startDate = result.startDate
                endDate = result.endDate
            }
            let billingColumns = []

            if (columns?.includes('Billing Status')) {
                billingStatus = true;
                billingColumns.push('Billing Status')
            }
            if (columns?.includes('Prepaid Usage')) {
                prepaidUsage = true;
                billingColumns.push('Prepaid Usage')
            }
            if (columns?.includes('RebootTrend')) {
                rebootTrend = true;

                let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7, true)
                startDateReboot = result.startDate
                endDateReboot = result.endDate
            }
            if (columns?.includes('PeakTemperature')) {
                peakTemperature = true;
            }
            if (columns?.includes('Clients Count')) {
                clientsCount = true;
            }
            let [ticketRes, firmwareRes, quoteRes, trafficRes, clientRes, connectivityRes, prepaidUsageRes, rebootTrendRes, peakTemperatureRes, clientsCountRes]: any = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url:`${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueIds.sort().join(',')}`}) : Promise.resolve({ data: null, error: null }),
                firmware ? this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url:`${process.env.FIRMWARE_URL}/firmware/upgrade/version/list?venueIds=${venueIds.sort().join(',')}`}) : Promise.resolve({ data: null, error: null }),
                cost || quoted || proposals ? this.apiClient.interMicroServiceCallWithSingleFlight({method:'GET', url:`${process.env.BILLING_URL}/venues/proposal/count?venueIds=${venueIds?.sort().join(',')}&proposalFilter=${quoteColumns?.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                traffic ? this.graphService.getTrafficForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                connectivity ? this.graphService.getCloudConnectivityForVenues(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                billingColumns.length ? this.getPrepaidByVenue(venueIds, billingColumns) : Promise.resolve({}),
                rebootTrend ? this.graphService.getRebootTrendForVenues(venueIds, startDateReboot, endDateReboot, timezoneOffset, isShastaAdmin) : Promise.resolve({}),
                peakTemperature ? this.graphService.getPeakTemperature(venueIds) : Promise.resolve({}),
                clientsCount ? this.graphService.getClientsCountForVenues(venueIds) : Promise.resolve({})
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
            if (quoteRes && quoteRes?.error) {
                this.error(`getVenues: Error in fetching quotes data: ${quoteRes?.error}`);
            } else if (quoteRes && quoteRes?.data) {
                quoteData = quoteRes?.data;
            }
            
            result = this.fetchData(result, { traffic, clients, cost, quoted, proposals, firmware, ticket, connectivity, billingStatus, prepaidUsage, rebootTrend, peakTemperature, clientsCount }, firmwareData, ticketData, quoteData, trafficRes, clientRes, connectivityRes, prepaidUsageRes, rebootTrendRes, peakTemperatureRes, clientsCountRes);
        }
        return result;
    }

    fetchData(data: any, fields: { traffic: boolean, clients: boolean, cost: boolean, quoted: boolean, proposals: boolean, firmware: boolean, ticket: boolean, connectivity: boolean, billingStatus: boolean, prepaidUsage: boolean, rebootTrend: boolean, peakTemperature: boolean, clientsCount: boolean }, firmwareRes: any, ticketRes: any, quoteRes: any, trafficRes: any, clientRes: any, connectivityRes: any, prepaidUsageRes: any, rebootTrendRes: any, peakTemperatureRes: any, clientsCountRes: any) {
        return data.map((item: any) => {
            if (item.venueId != null) {
                let { traffic, clients, cost, quoted, proposals, firmware, ticket, connectivity, billingStatus, prepaidUsage, rebootTrend, peakTemperature, clientsCount } = fields;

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

                if (connectivity) {
                    item["connectivity"] = {};
                    item["connectivity"]["data"] = connectivityRes[item?.venueId] || [];
                    let overallConnected = 0
                    let length = item["connectivity"]["data"].length
                    for(let i = 0; i < length; i++) {
                        overallConnected += item["connectivity"]["data"][i]["percentageConnected"]
                    }
                    item["connectivity"]["percentageOverallConnected"] = length > 0 ? Math.round(overallConnected / length) : 0;
                }

                if (rebootTrend) {
                    item["rebootTrend"] = rebootTrendRes[item?.venueId] || [];
                }

                if (peakTemperature) {
                    const _peakTemperatureRes = peakTemperatureRes[item?.venueId];
                    if (_peakTemperatureRes) {
                        item['peak_temperature'] = _peakTemperatureRes[0]
                    }
                }

                if (clientsCount) {
                    item['clientsCount'] = clientsCountRes[item?.venueId] || 0;
                }

                if (ticket && ticketRes) {
                    for (let i = 0; i < ticketRes?.length; i++) {
                        if (ticketRes[i]?.venueId == item.venueId) {
                            item['tickets'] = ticketRes[i]?.tickets;
                        }
                    }
                }

                if(prepaidUsage && prepaidUsageRes) {
                    item['prepaidUsage'] = prepaidUsageRes[item?.venueId]?.prepaidUsage || 0;
                    const venueKey:any = item?.venueId;
                    item['totalPrepaid'] = prepaidUsageRes[venueKey]?.totalPrepaid || 0;        
                }
                if(billingStatus && prepaidUsageRes){
                    item['billingStatus'] = prepaidUsageRes[item?.venueId]?.billingStatus || {
                        "prepaidAvailableTill": null,
                        "status": "no_prepaid",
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
            }
            return item;
        })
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

    buildVenueHierarchy(data: any, root: any) {
        if (!data?.length) {
            return [];
        }
        for (let i = 0; i < data.length; i++) {
            if (data[i].venueId != null) {
                this.buildTree({ ...data[i], children: [] }, root);
            }
        }
        return root;
    }

    async getVirtualWarehouse(orgId: number) {
        return await this.DataSource.execute(`select org.org_id as "orgId", venue.venue_id as "venueId" from "Organization" org
        left join "Venue" venue
        on venue.org_id = org.org_id and venue.is_active = true
        where org.is_active = true and org_type_id = ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID} and 
        parent_org_id = (select org_id from "Organization" where is_active = true and ${orgId} = any(children)
        and org_type_id = ${CONSTANT.LEVEL_TYPE.MSP.ID} and array_length(parent_path,1) = 1);`)
    }
}
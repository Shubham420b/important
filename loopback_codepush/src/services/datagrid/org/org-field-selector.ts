import { injectable, BindingScope } from "@loopback/core";
import { BaseSelector } from "../utility";

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgFieldSelector{
    constructor(
    ) {}

    private helper(key:string, root: any, parentPath: any, keyId: number, index: number): any {

        if (Array.isArray(root)) {
            var obj = root.find(function (it) {
                return it[key] === keyId && !it?.infraItemId
            })
            if (obj) {
                if (index == parentPath?.length) {
                    return obj;
                } else {
                    return this.helper(key, obj, parentPath, parentPath[index], index + 1);
                }
            }
            return obj;
        } else {

            if (root[key] == keyId && !root?.infraItemId) {
                if (index == parentPath?.length) {
                    return root;
                } else {
                    return this.helper(key, root?.children, parentPath, parentPath[index], index + 1);
                }
            } else {
                return this.helper(key, root?.children, parentPath, parentPath[index - 1], index);
            }
        }

    }

    private buildTree(key:string, obj: any, root: any, topVenueParentLength: number = 0) {
        var res = null;
        const parentPath = obj?.parentPath || [];
        if (!parentPath || parentPath?.length == topVenueParentLength) {
            root.push({ ...obj });
        } else {
            res = this.helper(key,root, parentPath, parentPath[topVenueParentLength], topVenueParentLength + 1);
            if (res) {
                res.children?.push({ ...obj });
            }
        }
    }

    buildHierarchy(data: any, params:{topVenueParentLength?: number, includeOrgs?: boolean, orgId?: number, level?: number}) {
        if (!data?.length) {
            return [];
        }
        const {topVenueParentLength,includeOrgs, orgId, level} = {topVenueParentLength:0,includeOrgs:false, orgId:0, ...params}
        const infraData: Map<number, any[]> = new Map<number, any[]>();
        const orgData: any[] = [];
        const root: any[] = [];
        for (let i = 0; i < data.length; i++) {
            if (data[i]?.infraItemId) {
                const _infra = infraData.get(data[i].venueId) || [];
                _infra.push(data[i]);
                infraData.set(data[i].venueId, _infra);
            }
            else if (data[i]?.venueId) {
                data[i].children = infraData.get(data[i].venueId) || [];
                this.buildTree('venueId',data[i], root,topVenueParentLength);
            } else {
                data[i].children = [];
                orgData.push(data[i]);
            }
        }
        if(!root.length && !includeOrgs){
            return data;
        }
        if (includeOrgs && orgData.length) {
            if(!orgId){
                for (let i = 0; i < orgData.length; i++) {
                    orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
                    // orgData[i].leafNode = orgData[i].children?.length == 0;
                }
                return orgData;
            }
            let res: any = [];
            for (let i = 0; i < orgData.length; i++) {
                orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
                // orgData[i].leafNode = orgData[i].children?.length ? false : orgData[i].leafNode;
                this.buildTree('orgId',orgData[i], res, level);
            }
            const currentOrgInResult = orgData.some((o: any) => o.orgId == orgId);
            return (currentOrgInResult ? [] : root.filter((it: any) => it.orgId == orgId)).concat(res);
            
        }
        return root;
    }

    orgColumnsSet: Set<string> = new Set(['orgId', 'orgTypeId', 'orgName', 'leafNode']);

    orgColumnsSetDesc: Map<string, string> = new Map([
        [`orgId`,`org.org_id as "orgId"`],
        [`parentPath`, `org.parent_path as "parentPath"`],
        [`orgTypeId`,`org.org_type_id as "orgTypeId"`],
        [`orgName`,`org.display_name as "orgName"`],
        ['leafNode', `case when org_type_id = 3 then case when exists (select 1 from "Venue" where org_id = org.org_id and is_active = true) then false else org.leaf_node end else org.leaf_node end as "leafNode"`],
        ['country','org.country as "country"'],
        ['orgState',`org.state as "orgState"`],
        ['createdAt', `org.created_at as "createdAt"`],
        ['onlineInfras',`count(distinct infra_item_id) filter (where status = 'connected')::integer as "onlineInfras"`],
        ['totalInfras',`count(distinct infra_item_id)::integer as "totalInfras"`],
        ['offlineAP',`count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 1 and enabled = true)::integer as "offlineAP"`],
        ['apCount',`count(distinct infra_item_id) filter (where infra_category = 1)::integer as "apCount"`],
        ['offlineSwitch',`count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 2 and enabled = true)::integer as "offlineSwitch"`],
        ['switchCount',`count(distinct infra_item_id) filter (where infra_category = 2)::integer as "switchCount"`],
        ['onlineVenue',`count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"`],
        ['totalVenue',`count(distinct venue.venue_id)::integer as "totalVenue"`],
        ['liveSites', `count(distinct venue.venue_id) filter (where venue.state = 4 and venue.venue_type = 1)::integer as "liveSites"`],
        ['optAlarmCount',`count(distinct id) filter (where alert_type = 'alarm')::integer as "optAlarmCount"`],
        ['optTicketCount',`count(distinct id) filter (where alert_type = 'ticket')::integer as "optTicketCount"`],
        ['optScheduleCount',`count(distinct id) filter (where alert_type = 'notification')::integer as "optScheduleCount"`],
        [`zone`,`case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`],
        [`majorAlarms`,`count(distinct alert.id) filter (where alert_type = 'alarm' and alert_impact = 1)::integer as "majorAlarms"`],
        [`criticalAlarms`,`count(distinct alert.id) filter (where alert_type = 'alarm' and alert_impact = 2)::integer as "criticalAlarms"`],
        [`majorAlarmOrgs`,`array_agg(distinct alert.org_id) filter (where alert_type = 'alarm' and alert_impact = 1)::int[] as "majorAlarmOrgs"`],
        [`criticalAlarmOrgs`,`array_agg(distinct alert.org_id) filter (where alert_type = 'alarm' and alert_impact = 2)::int[] as "criticalAlarmOrgs"`],
        [`orgAddress`,`address as "orgAddress"`],
        ['deploymentSites', `count(distinct venue.venue_id) filter (where venue.state = 1 and venue.venue_type = 1)::integer as "deploymentSites"`],
        ['designSites', `count(distinct venue.venue_id) filter (where venue.state = 2 and venue.venue_type = 1)::integer as "designSites"`],
        ['highlighted', 'true as highlighted'],
        ['uptimeReported',`coalesce(round(avg(uptime_reported::numeric) filter (where infra.status = 'connected' and infra.enabled = true), 0)::double precision,0) as "uptimeReported"`],
        ['realInfras', 'bool_or(infra.real_infra) "realInfras"']
    ])

    orgAlarmColumnsSetDesc: Map<string, string> = new Map([
        [`orgId`,`org.org_id as "orgId"`],
        [`parentPath`, `org.parent_path as "parentPath"`],
        [`orgTypeId`,`org.org_type_id as "orgTypeId"`],
        [`orgName`,`org.display_name as "orgName"`],
        ['leafNode', `CASE WHEN org.org_type_id IN (2,3) AND (COALESCE(a."criticalAlarms", 0) + COALESCE(a."majorAlarms", 0)) > 0 THEN false ELSE true END AS "leafNode"`],
        ['country','org.country as "country"'],
        ['orgState',`org.state as "orgState"`],
        ['createdAt', `org.created_at as "createdAt"`],
        ['onlineInfras',`COALESCE(i."onlineInfras", 0)    AS "onlineInfras"`],
        ['totalInfras',`COALESCE(i."totalInfras", 0)     AS "totalInfras"`],
        ['offlineAP',`COALESCE(i."offlineAP", 0)       AS "offlineAP"`],
        ['apCount',`COALESCE(i."apCount", 0)         AS "apCount"`],
        ['offlineSwitch',`COALESCE(i."offlineSwitch", 0)   AS "offlineSwitch"`],
        ['switchCount',`COALESCE(i."switchCount", 0)     AS "switchCount"`],
        ['onlineVenue',`count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"`],
        ['totalVenue',`count(distinct venue.venue_id)::integer as "totalVenue"`],
        ['liveSites', `count(distinct venue.venue_id) filter (where venue.state = 4 and venue.venue_type = 1)::integer as "liveSites"`],
        ['optAlarmCount',`count(distinct id) filter (where alert_type = 'alarm')::integer as "optAlarmCount"`],
        ['optTicketCount',`count(distinct id) filter (where alert_type = 'ticket')::integer as "optTicketCount"`],
        ['optScheduleCount',`count(distinct id) filter (where alert_type = 'notification')::integer as "optScheduleCount"`],
        [`zone`,`CASE WHEN COALESCE(a."criticalAlarms", 0) > 0 THEN '${CONSTANT.ALARM_ZONE.RED_ZONE}' WHEN COALESCE(a."majorAlarms", 0) > 0 THEN '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' ELSE '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' END AS zone`],
        [`majorAlarms`,`COALESCE(a."majorAlarms", 0)     AS "majorAlarms"`],
        [`criticalAlarms`,`COALESCE(a."criticalAlarms", 0)  AS "criticalAlarms"`],
        [`majorAlarmOrgs`,` a."majorAlarmOrgs"`],
        [`criticalAlarmOrgs`,`a."criticalAlarmOrgs"`],
        [`orgAddress`,`address as "orgAddress"`],
        ['deploymentSites', `count(distinct venue.venue_id) filter (where venue.state = 1 and venue.venue_type = 1)::integer as "deploymentSites"`],
        ['designSites', `count(distinct venue.venue_id) filter (where venue.state = 2 and venue.venue_type = 1)::integer as "designSites"`],
        ['highlighted', 'true as highlighted'],
        ['uptimeReported',`COALESCE(i."uptimeReported", 0)  AS "uptimeReported"`],
        ['realInfras', 'COALESCE(i."realInfras", false)  AS "realInfras"']
    ])

    venueColumnsSet:Set<string> = new Set(['venueId', 'venueName', 'orgId', 'leafNode', 'venueType'])

    /**
     * Alarm-dashboard-optimised venue column descriptors.
     * Reads pre-aggregated values from:
     *   iv  → infra_venue_agg  (infrastructure metrics rolled up per venue)
     *   av  → alert_venue_agg  (alarm counts rolled up per venue)
     * instead of joining Infrastructure / alert directly and using GROUP BY aggregates.
     */
    venueAlarmColumnsSetDesc: Map<string, string> = new Map([
        [`orgId`,               `venue.org_id as "orgId"`],
        [`parentPath`,          `venue.parent_path as "parentPath"`],
        [`venueId`,             `venue.venue_id as "venueId"`],
        [`venueName`,           `name as "venueName"`],
        [`leafNode`,            `leaf_node as "leafNode"`],   // overridden by _configureColumnsAndJoins
        [`venueType`,           `venue_type as "venueType"`],
        [`createdAt`,           `venue.created_at as "createdAt"`],
        [`country`,             `venue.country`],
        // ── Infrastructure (from infra_venue_agg) ──────────────────────────────
        [`onlineInfras`,        `COALESCE(iv."onlineInfras",   0)     AS "onlineInfras"`],
        [`totalInfras`,         `COALESCE(iv."totalInfras",    0)     AS "totalInfras"`],
        [`offlineAP`,           `COALESCE(iv."offlineAP",      0)     AS "offlineAP"`],
        [`apCount`,             `COALESCE(iv."apCount",        0)     AS "apCount"`],
        [`offlineSwitch`,       `COALESCE(iv."offlineSwitch",  0)     AS "offlineSwitch"`],
        [`switchCount`,         `COALESCE(iv."switchCount",    0)     AS "switchCount"`],
        [`uptimeReported`,      `COALESCE(iv."uptimeReported", 0)     AS "uptimeReported"`],
        [`realInfras`,          `COALESCE(iv."realInfras",     false) AS "realInfras"`],
        // ── Alarms (from alert_venue_agg) ─────────────────────────────────────
        [`zone`,                `CASE WHEN COALESCE(av."criticalAlarms", 0) > 0 THEN '${CONSTANT.ALARM_ZONE.RED_ZONE}' WHEN COALESCE(av."majorAlarms", 0) > 0 THEN '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' ELSE '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' END AS zone`],
        [`majorAlarms`,         `COALESCE(av."majorAlarms",    0)     AS "majorAlarms"`],
        [`criticalAlarms`,      `COALESCE(av."criticalAlarms", 0)     AS "criticalAlarms"`],
        [`majorAlarmVenues`,    `av."majorAlarmVenues"`],
        [`criticalAlarmVenues`, `av."criticalAlarmVenues"`],
        // ── Other columns (unchanged) ──────────────────────────────────────────
        [`onlineVenue`,         `count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"`],
        [`totalVenue`,          `coalesce(array_length(venue.children,1), 0)+1::integer as "totalVenue"`],
        [`liveSites`,           `count(distinct venue.venue_id) filter (where venue.state = 4)::integer as "liveSites"`],
        [`venueAddress`,        `venue_address as "venueAddress"`],
        [`venueState`,          `venue.state as "venueState"`],
        [`venueNotes`,          `venue.venue_notes as "venueNotes"`],
        [`highlighted`,         `true as highlighted`],
    ])

    venueColumnsSetDesc: Map<string, string> = new Map([
        [`orgId`,`venue.org_id as "orgId"`],
        [`parentPath`,`venue.parent_path as "parentPath"`],
        ['venueId','venue.venue_id as "venueId"'],
        ['venueName', 'name as "venueName"'],
        ['leafNode', 'leaf_node as "leafNode"'],
        [`venueType`,`venue_type as "venueType"`],
        ['createdAt', `venue.created_at as "createdAt"`],
        ['country','venue.country'],
        ['site_leaf_node','true as "leafNode"'],
        ['alarm_leaf_node', `case when exists (
            select venue_id from "alert" where venue_id in (select unnest(children) from "Venue" where venue_id = venue.venue_id) and alert_type = 'alarm'
            ) then true
            else false end as "leafNode"`],
        ['onlineInfras',`count(distinct infra_item_id) filter (where status = 'connected')::integer as "onlineInfras"`],
        ['totalInfras',`count(distinct infra_item_id)::integer as "totalInfras"`],
        ['offlineAP',`count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 1 and enabled = true)::integer as "offlineAP"`],
        ['apCount',`count(distinct infra_item_id) filter (where infra_category = 1)::integer as "apCount"`],
        ['offlineSwitch',`count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 2 and enabled = true)::integer as "offlineSwitch"`],
        ['switchCount',`count(distinct infra_item_id) filter (where infra_category = 2)::integer as "switchCount"`],
        ['onlineVenue',`count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"`],
        ['totalVenue',`coalesce(array_length(venue.children,1), 0)+1::integer as "totalVenue"`],
        ['optAlarmCount',`count(distinct id) filter (where alert_type = 'alarm')::integer as "optAlarmCount"`],
        ['optTicketCount',`count(distinct id) filter (where alert_type = 'ticket')::integer as "optTicketCount"`],
        ['optScheduleCount',`count(distinct id) filter (where alert_type = 'notification')::integer as "optScheduleCount"`],
        ['liveSites', `count(distinct venue.venue_id) filter (where venue.state = 4)::integer as "liveSites"`],
        [`zone`,`case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`],
        [`majorAlarms`,`count(distinct alert.id) filter (where alert_type = 'alarm' and alert_impact = 1)::integer as "majorAlarms"`],
        [`criticalAlarms`,`count(distinct alert.id) filter (where alert_type = 'alarm' and alert_impact = 2)::integer as "criticalAlarms"`],
        [`majorAlarmVenues`,`array_agg(distinct alert.venue_id) filter (where alert_type = 'alarm' and alert_impact = 1)::int[] as "majorAlarmVenues"`],
        [`criticalAlarmVenues`,`array_agg(distinct alert.venue_id) filter (where alert_type = 'alarm' and alert_impact = 2)::int[] as "criticalAlarmVenues"`],
        [`venueAddress`,`venue_address as "venueAddress"`],
        [`venueState`,`venue.state as "venueState"`],
        ['uptimeReported',`coalesce(round(avg(uptime_reported::numeric) filter (where infra.status = 'connected' and infra.enabled = true), 0)::double precision,0) as "uptimeReported"`],
        ['realInfras', 'bool_or(infra.real_infra) "realInfras"'],
        ['venueNotes', 'venue.venue_notes as "venueNotes"'],
    ])

    async getOrgOrderBy(order: string) {
        return new Map([
            ['name',`lower(display_name) ${order}`],
            ['country',`country ${order}`],
            ['venues', `"totalVenue" ${order}`],
            ['infrastructure', `"totalInfras" ${order}`],
            ['livesites', `"liveSites" ${order}`],
            ['designsites', `"designSites" ${order}`],
            ['deploymentsites', `"deploymentSites" ${order}`],
            ['state', `"orgState" ${order}`],
            ['alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower(display_name) asc`],
            ['uptime', `"realInfras" desc nulls last, "uptimeReported" ${order}`],
            ['createdat',`"createdAt" ${order}`]
        ]) 
    }

    async getVenueOrderBy(order: string) {
        return new Map([
            ['name',`lower(name) ${order}`],
            ['country',`country ${order}`],
            ['venues', `"totalVenue" ${order}`],
            ['infrastructure', `"totalInfras" ${order}`],
            ['livesites', `"liveSites" ${order}`],
            ['designsites', `lower(name) ${order}`],
            ['deploymentsites', `lower(name) ${order}`],
            ['state',`"venueState" ${order}`],
            ['alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower(name) asc`],
            ['uptime', `"realInfras" desc nulls last, "uptimeReported" ${order}`],
            ['createdat',`"createdAt" ${order}`]
        ]) 
    }

    async getVenueCTESetDesc(params: any) {
        let {venueCTEalertJoin, filter, orgId, getVenuesBusiness, venueState, isMSPView} = params
        return new Map([
            ['getAlarmsVenue',
            `
            org_venue_list as (
                select array_append(children, org_id) as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            site_view as (
                select venue_id, children from public."Venue" where is_active = true and org_id in (${getVenuesBusiness}) ${venueState}
            )
            ,
            venue_list as (
                select distinct(site_view.venue_id) from alert join 
                site_view on ${venueCTEalertJoin}
                where alert_type = 'alarm' ${filter == 'Critical' ? `and alert_impact = 2` : filter == 'Major' ? `and alert_impact = 1` : filter == 'Issues' ? `` : `and (alert_impact = 1 or alert_impact = 2)`}
            )
            `
            ],
            [`getVenuesUnderOrg`,
            `
            org_venue_list as (
                select array_append(children, org_id) as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            site_view as (
                select venue_id, children, venue_type from public."Venue" where is_active = true and org_id in (select unnest(org_id) from org_venue_list) ${isMSPView ? `and venue_type = 1` : ''}
            )
            `],
            ['alert', `alert as ( 
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
            )`],
            [`venue_infra_counts`,
            `venue_infra_counts as (select venue.venue_id, venue.org_id,
                count(distinct infra_item_id)::integer as _totalinfras,
                  count(distinct infra_item_id) filter(where real_infra = true) as _totalrealinfras,
                count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) as _onlineinfras
                from "Venue" venue
                       left join (select * from "Infrastructure" where is_active = true) infras
                          on(venue.venue_id = infras.venue_id or infras.venue_id  = any(venue.children))
                       where venue.is_active = true
                group by venue.venue_id, venue.org_id
               )`],
            [
                // Expands each venue in site_view to (root, self) ∪ (root, each child).
                // Analogue of org_scope — downstream CTEs join on simple equality instead of OR/ANY.
                'venue_scope',
                `venue_scope AS (
                    SELECT venue_id AS root_venue_id, venue_id AS target_venue_id
                    FROM site_view

                    UNION ALL

                    SELECT venue_id AS root_venue_id, child_id AS target_venue_id
                    FROM site_view, UNNEST(children) AS child_id
                    WHERE children IS NOT NULL
                )`
            ],
            [
                // Flattens open major/critical alarms into (id, alert_impact, root_venue_id, target_venue_id) rows.
                // Handles both alert.venue_id and alert.affected_venues in one pass;
                // joining to venue_scope ensures only in-scope venue IDs are included.
                'alarm_target',
                `alarm_target AS (
                    SELECT a.id, a.alert_impact, vs.root_venue_id, vs.target_venue_id
                    FROM alert a
                    JOIN venue_scope vs ON vs.target_venue_id = a.venue_id
                    WHERE a.alert_impact IN (1, 2)  -- alert_type='alarm' already filtered in the alert CTE

                    UNION ALL

                    SELECT a.id, a.alert_impact, vs.root_venue_id, vs.target_venue_id
                    FROM alert a
                    CROSS JOIN LATERAL UNNEST(a.affected_venues) AS av(target_venue_id)
                    JOIN venue_scope vs ON vs.target_venue_id = av.target_venue_id
                    WHERE a.alert_impact IN (1, 2)  -- alert_type='alarm' already filtered in the alert CTE
                )`
            ],
            [
                // Aggregates infra metrics per root venue via venue_scope — simple equality join,
                // no OR / ANY conditions.
                'infra_venue_agg',
                `infra_venue_agg AS (
                    SELECT
                        vs.root_venue_id,
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'connected')::int                                        AS "onlineInfras",
                        COUNT(DISTINCT i.infra_item_id)::int                                                                               AS "totalInfras",
                        COALESCE(ROUND(AVG(i.uptime_reported::numeric) FILTER (WHERE i.status = 'connected' AND i.enabled = true), 0)::double precision, 0) AS "uptimeReported",
                        BOOL_OR(i.real_infra)                                                                                              AS "realInfras",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'disconnected' AND i.infra_category = 1 AND i.enabled = true)::int AS "offlineAP",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.infra_category = 1)::int                                          AS "apCount",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'disconnected' AND i.infra_category = 2 AND i.enabled = true)::int AS "offlineSwitch",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.infra_category = 2)::int                                          AS "switchCount"
                    FROM venue_scope vs
                    JOIN infra_base i ON i.venue_id = vs.target_venue_id  -- reads shared scan, not raw table
                    GROUP BY vs.root_venue_id
                )`
            ],
            [
                // Aggregates alarm counts per root venue from alarm_target — zero additional joins,
                // just GROUP BY.  hasChildAlarms is true when any alarm targets a child (target ≠ root).
                'alert_venue_agg',
                `alert_venue_agg AS (
                    SELECT
                        root_venue_id,
                        COUNT(DISTINCT id) FILTER (WHERE alert_impact = 2)::int              AS "criticalAlarms",
                        COUNT(DISTINCT id) FILTER (WHERE alert_impact = 1)::int              AS "majorAlarms",
                        ARRAY_AGG(DISTINCT target_venue_id) FILTER (WHERE alert_impact = 2)::int[] AS "criticalAlarmVenues",
                        ARRAY_AGG(DISTINCT target_venue_id) FILTER (WHERE alert_impact = 1)::int[] AS "majorAlarmVenues",
                        BOOL_OR(target_venue_id <> root_venue_id)                           AS "hasChildAlarms"
                    FROM alarm_target
                    GROUP BY root_venue_id
                )`
            ]
        ])
    }
}
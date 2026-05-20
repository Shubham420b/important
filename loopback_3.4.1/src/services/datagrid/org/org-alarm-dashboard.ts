import { BindingScope, inject, injectable } from "@loopback/core"
import { BaseLogger } from "../../../logging"
import { DbDataSource } from "../../../datasources"
import { AuthenticationBindings } from "@loopback/authentication"
import { GraphService } from "../.."
import { OrgFieldSelector, OrgFilterGrid, OrgUtilGrid } from "."
import { APIClient, APIClientBindings } from "../../../components"

interface AlarmDashboardParams {
    orgId: number
    offset: number
    limit: number
    response: string
    filter: string
    getAlarms: Boolean
    viewType: string
    columns: string
    exportData: boolean
    orgViewRes: any
    timezoneOffset: string
    orderBy: string
    order: string
    search: string
    state: string
    traffic: boolean
    clients: boolean
    ticket: boolean
    proposedAmt: boolean
    proposedSubscription: boolean
    getOnlineVenueCount: boolean
    getOptCount: boolean
    getZone: boolean
    isFilter: boolean
    buildHierarchy: boolean
    orgType: number | undefined
    level: number
    leafNode?: boolean
    allowedVenue: any
    traverseVenues: boolean
    isShasta: boolean
    isMSP: boolean
    isSubMSP: boolean
    isBusiness: boolean
    isMSPView: boolean
    isLeafNodeBusView: boolean
    orgWhereClauseSet: Set<string>
    venueWhereClauseSet: Set<string>
    getCurrentOrg: boolean
    getCloudConnectivity: boolean
    startDate: string
    endDate: string
    getTasks: boolean
    getRebootTrend: boolean
    startDateReboot: string
    endDateReboot: string
    getClientsCount: boolean
}

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgAlarmDashboard extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.org-field-selector") private orgFieldSelector: OrgFieldSelector,
        @inject("services.org-filter-grid") private orgFilterGrid: OrgFilterGrid,
        @inject("services.org-util-grid") private orgListUtil: OrgUtilGrid,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`user:${currentUser?.identityId || 'unknown'}`, url:currentUser.url, os:currentUser.os, browser:currentUser.browser})
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Builds the alarm-specific CTE block that identifies which orgs have open
     * alarms and expands parent paths to include intermediate orgs.
     * The result is registered into orgCTESetDesc under the key 'getAlarms'.
     */
    private _buildAlarmCTE(p: {
        orgId: number
        filter: string
        findTopLevel: string
    }): string {
        const { orgId, filter, findTopLevel } = p
        return `
        org_alarm_view as (
            select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
        ),
        alarm_org_list as (
            select distinct(al.org_id), org.parent_path as "parentPath"
            from "alert" al join org_alarm_view on (org_alarm_view."org_id" = al.org_id)
            left join "Organization" org on (org.org_id = al.org_id)
            where alert_type = 'alarm' ${filter == 'Critical' ? `and alert_impact = 2` : filter == 'Major' ? `and alert_impact = 1` : filter == 'Issues' ? `` : `and (alert_impact = 1 or alert_impact = 2)`}
        ),
        alarm_required_org as (
            select parent_list.org_id, parent_path as "parentPath"
            from (
                    select distinct _org_id as org_id from alarm_org_list, unnest("parentPath")  _org_id
            ) as parent_list
            left join alarm_org_list
            on(parent_list.org_id = alarm_org_list.org_id)
            left join "Organization" org on (parent_list.org_id = org.org_id)
            where alarm_org_list.org_id is null and (org_type_id = 2 or org_type_id = 3)
        ),
        org_combined as (
            select alarm_org_list.* from alarm_org_list
            union
            select alarm_required_org.* from alarm_required_org
        ),
        org_list as (
        select * from org_combined
        ${findTopLevel}
        ),
        org_scope AS (
            SELECT
                ol.org_id AS root_org_id,
                ol.org_id AS target_org_id
            FROM org_list ol
            JOIN "Organization" o
            ON o.org_id = ol.org_id
            WHERE o.is_active = true
            AND o.org_type_id <> 4

            UNION ALL

            SELECT
                s.root_org_id,
                c.org_id AS target_org_id
            FROM org_scope s
            JOIN "Organization" c
            ON c.parent_org_id = s.target_org_id
            AND c.is_active = true
            AND c.org_type_id <> 4
        )
        `
    }

    /**
     * Configures column sets, join arrays, and CTE sets based on the requested
     * viewType, columns, and org context.
     *
     * Mutates (in-place): orgColumnsSet, venueColumnsSet, venueColumnsSetDesc,
     *                      orgCTESet, venueCTESet
     * Returns: orgJoinClauseSet, venueJoinClauseSet, and boolean feature flags
     *          derived from the requested columns.
     */
    private _configureColumnsAndJoins(p: {
        orgType: number | undefined
        isMSPView: boolean
        viewType: string
        columns: string
        orgViewRes: any
        orgColumnsSet: Set<string>
        venueColumnsSet: Set<string>
        venueColumnsSetDesc: Map<string, string>
        orgCTESet: Set<string>
        venueCTESet: Set<string>
    }): {
        orgJoinClauseSet: string[]
        venueJoinClauseSet: string[]
        getOnlineVenueCount: boolean
        getOptCount: boolean
        getCloudConnectivity: boolean
        getRebootTrend: boolean
        ticket: boolean
    } {
        const { orgType, isMSPView, viewType, columns, orgViewRes,
                orgColumnsSet, venueColumnsSet, venueColumnsSetDesc, orgCTESet, venueCTESet } = p

        const orgJoinClauseSet: string[] = []
        const venueJoinClauseSet: string[] = []
        let getOnlineVenueCount = false
        let getOptCount = false
        let getCloudConnectivity = false
        let getRebootTrend = false
        let ticket = false

        // ── Joins ─────────────────────────────────────────────────────────────
        if (viewType == 'Network' || (viewType == 'Business' && columns?.includes('infrastructure'))) {
            orgJoinClauseSet.push(`left join infra_org_agg i ON i.root_org_id = org.org_id`)
            venueJoinClauseSet.push(`left join infra_venue_agg iv ON iv.root_venue_id = venue.venue_id`)
        }
        if (columns?.includes('venue') || columns?.includes('livesites')) {
            orgJoinClauseSet.push(`left join "Venue" venue on ((org.org_id = venue.org_id or venue.org_id = any(org.children))and venue.is_active = true)`)
        }
        if (viewType == 'Network' || columns?.includes('alarms')) {
            orgJoinClauseSet.push(`LEFT JOIN alert_org_agg a ON a.root_org_id = org.org_id`)
        }
        // alert_venue_agg is always joined — needed for zone and leafNode on every venue row
        venueJoinClauseSet.push(`left join alert_venue_agg av ON av.root_venue_id = venue.venue_id`)

        // ── Column selectors ──────────────────────────────────────────────────
        if (orgType == 2 || (orgType == 1 && isMSPView) || orgType == 3) {
            if (columns?.includes('state')) {
                venueColumnsSet.add('venueState')
            }
            if (columns?.includes('infrastructure')) {
                orgColumnsSet.add(`onlineInfras`)
                orgColumnsSet.add(`totalInfras`)
                venueColumnsSet.add(`onlineInfras`)
                venueColumnsSet.add(`totalInfras`)
            }
            if (columns?.includes('uptime')) {
                orgColumnsSet.add(`uptimeReported`)
                venueColumnsSet.add(`uptimeReported`)
                orgColumnsSet.add(`realInfras`)
                venueColumnsSet.add(`realInfras`)
            }
            if (columns?.includes('venue')) {
                orgColumnsSet.add(`totalVenue`)
                venueColumnsSet.add(`totalVenue`)

                if (orgViewRes?.orgTypeId == 1) {
                    getOnlineVenueCount = true
                } else {
                    orgColumnsSet.add(`onlineVenue`)
                    venueColumnsSet.add(`onlineVenue`)
                    orgCTESet.add('venue_infra_counts')
                    orgJoinClauseSet.push(`left join venue_infra_counts on (venue_infra_counts.org_id = org.org_id or venue_infra_counts.org_id = any(org.children))`)
                    venueJoinClauseSet.push(`left join venue_infra_counts on (venue_infra_counts.venue_id = venue.venue_id or venue_infra_counts.venue_id = any(venue.children))`)
                }
            }
            if (columns?.includes('operations')) {
                getOptCount = true
            }
            if (columns?.includes('connectivity')) {
                getCloudConnectivity = true
            }
            if (columns?.includes('country')) {
                orgColumnsSet.add('country')
                venueColumnsSet.add('country')
            }
            if (columns?.includes('livesites')) {
                orgColumnsSet.add(`liveSites`)
                venueColumnsSet.add(`liveSites`)
            }
            if (columns?.includes('alarms')) {
                orgColumnsSet.add('criticalAlarms')
                orgColumnsSet.add('majorAlarms')
                orgColumnsSet.add('criticalAlarmOrgs')
                orgColumnsSet.add('majorAlarmOrgs')
                venueColumnsSet.add('criticalAlarms')
                venueColumnsSet.add('majorAlarms')
                venueColumnsSet.add('criticalAlarmVenues')
                venueColumnsSet.add('majorAlarmVenues')
            }
            if (columns?.includes('orgaddress')) {
                orgColumnsSet.add('orgAddress')
            }
            if (columns?.includes('venueaddress')) {
                venueColumnsSet.add('venueAddress')
            }
            if (columns?.includes('notes')) {
                orgColumnsSet.add('notes')
                venueColumnsSet.add('venueNotes')
            }
            if (columns?.includes('reboottrend')) {
                getRebootTrend = true
            }
            switch (viewType) {
                case 'Network':
                    ticket = true
                    orgColumnsSet.add(`offlineAP`)
                    orgColumnsSet.add(`apCount`)
                    orgColumnsSet.add(`offlineSwitch`)
                    orgColumnsSet.add(`switchCount`)
                    venueColumnsSet.add(`offlineAP`)
                    venueColumnsSet.add(`apCount`)
                    venueColumnsSet.add(`offlineSwitch`)
                    venueColumnsSet.add(`switchCount`)
                    break
                case 'Business':
                    break
            }
        }

        // ── Zone is always shown in alarm dashboard ────────────────────────────
        orgColumnsSet.add('zone')
        venueColumnsSet.add('zone')

        // ── CTE registration ──────────────────────────────────────────────────
        orgCTESet.add('getAlarms')
        if (viewType == 'Network' || columns?.includes('alarms')) orgCTESet.add('alert_org_agg')
        if (viewType == 'Network' || columns?.includes('infrastructure')) {
            orgCTESet.add('infra_base')      // shared scan — must precede both infra_org_agg and infra_venue_agg
            orgCTESet.add('infra_org_agg')
        }
        venueCTESet.add('getAlarmsVenue')  // defines site_view + venue_list
        venueCTESet.add('venue_scope')     // expands site_view to (root, target) pairs — must follow getAlarmsVenue
        venueCTESet.add('alarm_target')    // joins alert → venue_scope; handles venue_id + affected_venues — must follow venue_scope
        venueCTESet.add('alert_venue_agg') // always needed (zone + leafNode) — must follow alarm_target
        if (viewType == 'Network' || (viewType == 'Business' && columns?.includes('infrastructure'))) venueCTESet.add('infra_venue_agg')

        // ── leafNode expression for venues ─────────────────────────────────────
        if (isMSPView) {
            venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)
        } else {
            // hasChildAlarms is pre-computed in alert_venue_agg; COALESCE handles venues with no agg row (= no child alarms = leaf)
            venueColumnsSetDesc.set('leafNode', `COALESCE(NOT av."hasChildAlarms", true) AS "leafNode"`)
        }

        return { orgJoinClauseSet, venueJoinClauseSet, getOnlineVenueCount, getOptCount, getCloudConnectivity, getRebootTrend, ticket }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Main
    // ─────────────────────────────────────────────────────────────────────────

    async getAlarmDashboard(params: AlarmDashboardParams) {
        let {orgId, offset, limit, response, filter, getAlarms, viewType, columns, exportData, orgViewRes, timezoneOffset, orderBy, order, search, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, buildHierarchy, orgType, level, leafNode, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, isLeafNodeBusView, orgWhereClauseSet, venueWhereClauseSet, getCurrentOrg, getCloudConnectivity, startDate, endDate, getTasks, getRebootTrend, startDateReboot, endDateReboot, getClientsCount} = params

        // ── 1. Setup: CTE registries, column sets, order-by maps ──────────────
        const orgCTESet: Set<string> = new Set(['alert'])
        const orgCTESetDesc: Map<string, string> = new Map([
            ['alert', `alert as (
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open' and alert_type = 'alarm'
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
                // Single filtered scan of Infrastructure shared by both infra_org_agg and infra_venue_agg.
                'infra_base',
                `infra_base AS (
                    SELECT infra_item_id, org_id, venue_id, status, uptime_reported, real_infra, infra_category, enabled
                    FROM "Infrastructure"
                    WHERE is_active = true
                )`
            ],
            [
                'infra_org_agg',
                `infra_org_agg AS (
                    SELECT s.root_org_id,
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'connected')::int AS "onlineInfras",
                        COUNT(DISTINCT i.infra_item_id)::int AS "totalInfras",
                        COALESCE(ROUND(AVG(i.uptime_reported::numeric)FILTER (WHERE i.status = 'connected' AND i.enabled = true),0)::double precision,0) AS "uptimeReported",
                        BOOL_OR(i.real_infra) AS "realInfras",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'disconnected' AND i.infra_category = 1 AND i.enabled = true)::int AS "offlineAP",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.infra_category = 1)::int AS "apCount",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.status = 'disconnected' AND i.infra_category = 2 AND i.enabled = true)::int AS "offlineSwitch",
                        COUNT(DISTINCT i.infra_item_id) FILTER (WHERE i.infra_category = 2)::int AS "switchCount"
                    FROM org_scope s
                    JOIN infra_base i ON i.org_id = s.target_org_id  -- reads shared scan, not raw table
                    GROUP BY s.root_org_id
                )`
            ],
            [
                'alert_org_agg',
                `alert_org_agg AS (
                    SELECT
                        s.root_org_id,
                        COUNT(DISTINCT a.id) FILTER (WHERE a.alert_impact = 2)::int AS "criticalAlarms",
                        COUNT(DISTINCT a.id) FILTER (WHERE a.alert_impact = 1)::int AS "majorAlarms",
                        ARRAY_AGG(DISTINCT a.org_id) FILTER (WHERE a.alert_impact = 2)::int[] AS "criticalAlarmOrgs",
                        ARRAY_AGG(DISTINCT a.org_id) FILTER (WHERE a.alert_impact = 1)::int[] AS "majorAlarmOrgs"
                    FROM org_scope s
                    JOIN alert a ON a.org_id = s.target_org_id  -- reads alert CTE (already filtered to open alarms)
                    GROUP BY s.root_org_id
                )`
            ]
        ])

        const venueCTESet: Set<string> = new Set()
        let orgColumnsSet = this.orgFieldSelector.orgColumnsSet
        let orgColumnsSetDesc = this.orgFieldSelector.orgAlarmColumnsSetDesc
        let venueColumnsSet = this.orgFieldSelector.venueColumnsSet
        let venueColumnsSetDesc = this.orgFieldSelector.venueAlarmColumnsSetDesc
        let orgOrderBySet: Set<string> = new Set([orderBy])
        let venueOrderBySet: Set<string> = new Set([orderBy])
        let orgOrderBySetDesc = await this.orgFieldSelector.getOrgOrderBy(order)
        let venueOrderBySetDesc = await this.orgFieldSelector.getVenueOrderBy(order)

        // ── 2. State filter (adds to venueWhereClauseSet, marks isFilter) ─────
        if (state) {
            const stateFilterArray = await Util.toArray(state, true)
            const stateFilterQuery = `venue.state in (${stateFilterArray.map((it:any) => it).join(',')})`
            venueWhereClauseSet.add(stateFilterQuery)
            isFilter = true
        }

        let isSearchorFilter = search || isFilter || (filter != 'All' && response == 'Tree') ? true : false

        // ── 3. hasOnlyChild check (auto-expand MSP with single alarmed business) ─
        let hasOnlyChild: boolean = false
        if (orgViewRes?.orgTypeId == 2 && orgType == 2 && !search && filter == 'All' && level == 2) {
            let query = `
            with org_view as (
                select children from "Organization" where org_id = ${orgId}
            )
            select count(distinct org_id)::int from alerts where org_id in (select unnest(children) from org_view) and alert_type = 'alarm' and alert_status = 'open' and (alert_impact = 1 or alert_impact = 2)
            `
            let res = await this.dataSource.execute(query)
            hasOnlyChild = res[0]?.count == 1 ? true : false
        }

        // ── 4. Alarm CTE construction ──────────────────────────────────────────
        // Only show top-level MSPs/businesses in Shasta view when no filter/search is active
        const findTopLevel = isShasta && !isSearchorFilter && !exportData ?
            `where coalesce(array_length("parentPath", 1),0) = 1 ` : ''

        const alarmCTE = this._buildAlarmCTE({ orgId, filter, findTopLevel })
        orgCTESetDesc.set('getAlarms', alarmCTE)

        // ── 5. Column & join configuration ────────────────────────────────────
        // Roll up alerts to parent site venue when in MSP view or no filter active
        const venueState = !isSearchorFilter ? `and venue_type = 1` : ''
        const venueCTEalertJoin = isMSPView || filter == 'All' || search
            ? `((alert.venue_id = site_view.venue_id or alert.venue_id = any(site_view.children) or site_view.venue_id = any(alert.affected_venues) or (site_view.children && alert.affected_venues)))`
            : `(alert.venue_id = site_view.venue_id or site_view.venue_id = any(alert.affected_venues))`

        // In a business org, show only current org's venues unless search/filter is active
        const getVenuesBusiness = isSearchorFilter || exportData
            ? `select unnest(org_id) from org_venue_list`
            : `${orgId}`

        let venueCTESetDesc = await this.orgFieldSelector.getVenueCTESetDesc({venueCTEalertJoin, filter, orgId, getVenuesBusiness, venueState, isMSPView})

        const colResult = this._configureColumnsAndJoins({
            orgType, isMSPView, viewType, columns, orgViewRes,
            orgColumnsSet, venueColumnsSet, venueColumnsSetDesc, orgCTESet, venueCTESet
        })
        let orgJoinClauseSet = colResult.orgJoinClauseSet
        let venueJoinClauseSet = colResult.venueJoinClauseSet
        getOnlineVenueCount = colResult.getOnlineVenueCount
        getOptCount = colResult.getOptCount
        getCloudConnectivity = colResult.getCloudConnectivity
        getRebootTrend = colResult.getRebootTrend
        ticket = colResult.ticket

        // Anchor joins: every org/venue row must be in the alarm-filtered lists
        orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
        venueJoinClauseSet.unshift(`inner join venue_list vl on venue.venue_id = vl.venue_id`)

        // When no filter/search, restrict to direct children of the viewed org
        if (filter == 'All' && !isSearchorFilter) orgWhereClauseSet.add(`parent_org_id = ${orgId}`)

        // ── 6. Assemble CTE + where + order-by strings ────────────────────────
        let orgCTE = orgCTESet.size > 0 ? `with recursive ${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')} ` : ''
        let orgWhereClause = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''
        let orgOrderByClause = orgOrderBySet.size > 0 ? `order by ${orgOrderBySetDesc.get(orderBy)}` : ''
        let venueOrderByClause = venueOrderBySet.size > 0 ? `order by ${venueOrderBySetDesc.get(orderBy)}` : ''

        // ── 7. Query dispatch ─────────────────────────────────────────────────
        let mainQuery: string = ''

        // Special case: caller only wants the current org header row
        if (getCurrentOrg && !isSearchorFilter && !exportData) {
            let currentOrgRes = await this.orgListUtil.getCurrentOrgDataAlarmDashboard({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet, columns, orgCTESetDesc, getAlarms, startDate, endDate, viewType})
            return currentOrgRes
        }

        // Path A: search / filter / export / hasOnlyChild → hierarchical query
        if (isSearchorFilter || exportData || hasOnlyChild) {
            buildHierarchy = true

            let prefixOrgHighlighted = hasOnlyChild || !getAlarms ? `true as highlighted` : `false as highlighted`
            let orgHighlighted = search || hasOnlyChild || !getAlarms ? `true as highlighted` : `false as highlighted`

            orgColumnsSet.add('parentPath')
            venueColumnsSet.add('parentPath')
            venueCTESet.delete('alert')

            if (isMSPView) {
                venueWhereClauseSet.add('venue.venue_type = 1')
                venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)
            }

            orgOrderBySetDesc.set('name', `lower("orgName") ${order}`)
            orgOrderBySetDesc.set('alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower("orgName") asc`)
            venueOrderBySetDesc.set('name', `lower("venueName") ${order}`)
            venueOrderBySetDesc.set('alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower("venueName") asc`)

            let venueCombinedListSort = `order by len asc, ${venueOrderBySetDesc.get(orderBy)}`

            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},` : ''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},` : ''}`
            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields: string[] = fieldsRes.orgFields
            let venueFields: string[] = fieldsRes.venueFields

            // Prefix joins pull in ancestor orgs/venues that aren't matched
            // directly but are needed to build the complete hierarchy tree
            let orgPrefixJoinClauseSet: string[] = []
            let venuePrefixJoinClauseSet: string[] = []

            if (viewType == 'Network' || (viewType == 'Business' && columns?.includes('infrastructure'))) {
                orgPrefixJoinClauseSet.push(`LEFT JOIN infra_org_agg i ON i.root_org_id = org.org_id`)
                venuePrefixJoinClauseSet.push(`left join infra_venue_agg iv ON iv.root_venue_id = venue.venue_id`)
            }
            if (columns?.includes('venue')) {
                orgPrefixJoinClauseSet.push(`left join "Venue" venue on ((org.org_id = venue.org_id or venue.org_id = any(org.children))and venue.is_active = true)`)
            }
            if (viewType == 'Network' || (viewType == 'Business' && (columns?.includes('operations') || columns?.includes('alarms')))) {
                orgPrefixJoinClauseSet.push(`LEFT JOIN alert_org_agg a ON a.root_org_id = org.org_id`)
            }
            // alert_venue_agg is always joined for prefix venues too (zone + leafNode in venueAlarmColumnsSetDesc)
            venuePrefixJoinClauseSet.push(`left join alert_venue_agg av ON av.root_venue_id = venue.venue_id`)
            if (columns.includes('venue') && orgViewRes?.orgTypeId != 1) {
                orgPrefixJoinClauseSet.push(`left join venue_infra_counts on (venue_infra_counts.org_id = org.org_id)`)
                venuePrefixJoinClauseSet.push(`left join venue_infra_counts on (venue_infra_counts.venue_id = venue.venue_id or venue_infra_counts.venue_id = any(venue.children))`)
            }

            orgFields.push('highlighted')
            venueFields.push('highlighted')

            orgOrderBySetDesc.set('country', `country ${order}`)
            venueOrderBySetDesc.set('country', `country ${order}`)

            if (search) {
                let orgSearchSet: Set<string> = new Set([`org.display_name ilike '%${search}%'`])
                let venueSearchSet: Set<string> = new Set([`venue.name ilike '%${search}%'`])
                if (columns?.includes('notes')) {
                    orgSearchSet.add(`org.notes ilike '%${search}%'`)
                    venueSearchSet.add(`venue.venue_notes ilike '%${search}%'`)
                }

                orgColumnsSetDesc.set(`leafNode`, `case when org_type_id = 3 then false else org.leaf_node end as "leafNode"`)
                orgWhereClauseSet.add(`(${Array.from(orgSearchSet).join(' or \n')})`)
                venueWhereClauseSet.add(`(${Array.from(venueSearchSet).join(' or \n')})`)
            }

            // In search/filter, find all ancestor orgs required to complete the tree
            let orgTypeWhere = isShasta ? `and (org_type_id = 2 or org_type_id = 3)` : isMSP || isSubMSP ? `and (org_type_id = 2 or org_type_id = 3) and array_length(org.parent_path,1) > ${level - 1}` : isBusiness ? `and org_type_id = 3 and array_length(org.parent_path,1) > ${level - 1}` : `and org_type_id = 3`

            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            let orgWhereClauseLocal = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''

            // Mid-query: paginates top-level orgs and pulls all their descendants
            let midQuery = `
            top_orgs as (
                select "orgId"
                from org_combined_list_without_sort
                where coalesce(array_length("parentPath", 1),0) = ${level}
                order by coalesce(array_length("parentPath", 1),0) asc, ${orgOrderBySetDesc.get(orderBy)} limit ${limit} offset ${offset}
            ),
            org_combined_list as (
                select oclws.*,
                        coalesce(array_length("parentPath", 1), 0) as len
                from org_combined_list_without_sort oclws
                join top_orgs top
                    on (
                        oclws."orgId" = top."orgId"
                        or top."orgId" = any(oclws."parentPath")
                    )
                order by coalesce(array_length("parentPath", 1), 0) asc, ${orgOrderBySetDesc.get(orderBy)}
            ),
            venue_final_view as (
				select venue_combined_list.*
				from venue_combined_list
                where venue_combined_list."orgId" in (select "orgId" from org_combined_list) or venue_combined_list."orgId" = ${orgId}
                ${venueCombinedListSort}
			),
            union_venue_org as (
				select cast(null as integer) as "venueId", "orgId" from org_combined_list where len = ${level}
                union all
                select "venueId", cast(null as integer) as "orgId" from venue_combined_list where "orgId" = ${orgId} and len = 0
            ),
            final_org_list_sort as ( -- final orgs
                select org_combined_list.* from org_combined_list
                    join (select "orgId" from union_venue_org) unique_org
                on (org_combined_list."orgId" = unique_org."orgId" or
                unique_org."orgId" = any(org_combined_list."parentPath")
                )
            ),
            final_org_venue as (
            select cast(null as integer) as _venue_id, "orgId" from final_org_list_sort
                union all
            select "venueId" as _venue_id, cast(null as integer) as "orgId" from union_venue_org where "venueId" is not null
			),
            final_venue_list as ( -- final venues
                select
                ${Array.from(venueFields).map((it: string) => it === `"orgId"` ? `venue_final_view."orgId"` : it).join(',\n')}
                from venue_final_view
                join final_org_venue
				on ((final_org_venue._venue_id is null and final_org_venue."orgId" = venue_final_view."orgId") or
				   (final_org_venue._venue_id is not null and (
				   venue_final_view."venueId" = final_org_venue._venue_id or
					   final_org_venue._venue_id = venue_final_view."parentPath"[1]
				   ))
				   )
            )
            select ${venueFields.join(',')} from final_venue_list
            union all
            select ${orgFields.join(',')} from final_org_list_sort

            `
            if (isShasta) {
                midQuery = `
                _org_combined_list as (
                    select *,coalesce(array_length("parentPath", 1),0) as len
                    from org_combined_list_without_sort
                ),
                org_list_limit as (
                    select "orgId" from _org_combined_list where len = 1 limit ${limit} offset ${offset}
                ),
                org_combined_list as (
                    select _org_combined_list.* from _org_combined_list
                    join (select "orgId" from org_list_limit) unique_org
                    on (_org_combined_list."orgId" = unique_org."orgId" or
                        unique_org."orgId" = _org_combined_list."parentPath"[2]
                    )
                    order by len asc, ${orgOrderBySetDesc.get(orderBy)}
                ),
                venue_final_view as (
                    select venue_combined_list.*
                    from venue_combined_list inner join org_combined_list on (venue_combined_list."orgId" = org_combined_list."orgId") ${venueCombinedListSort}
                )
                select ${venueFields.join(',')} from venue_final_view
                union all
                select ${orgFields.join(',')} from org_combined_list
                `
            }

            let queryParams = {orgId, limit, offset, isShasta, cte, venueColumnsSet, venueColumnsSetDesc, venueJoinClauseSet, venuePrefixJoinClauseSet, venueWhereClause,
                venueOrderBySetDesc, orderBy, order, orgTypeWhere, orgColumnsSet, orgColumnsSetDesc, orgPrefixJoinClauseSet, orgOrderBySetDesc, venueFields, orgFields, getAlarms, midQuery, orgWhereClause: orgWhereClauseLocal, orgJoinClauseSet, orgHighlighted, orgType, venueCombinedListSort}

            if (!search && state) {
                mainQuery = await this.orgFilterGrid.getVenueStateQuery(queryParams)
            } else {
                mainQuery =
                `
                with recursive
                ${cte}
                venue_view as (
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')}
                    from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
                    ${venueWhereClause}
                ),
                required_venue as (
                    select parent_list.venue_id
                    from (
                        select distinct _venue_id as venue_id from venue_view, unnest("parentPath")  _venue_id
                    ) as parent_list
                    left join venue_view
                    on(parent_list.venue_id = venue_view."venueId")
                    where venue_view."venueId" is null
                ),
                prefix_venue_list as (
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')}
                    from "Venue" venue ${Array.from(venuePrefixJoinClauseSet).join('\n')}
                    where venue.venue_id in (select venue_id from required_venue) and venue.is_active = true
                ),
                venue_combined_list_without_sort as (
                select venue_view.*, true as highlighted
                from venue_view
                union all
                select prefix_venue_list.*, false as highlighted
                from prefix_venue_list
                ),
                venue_combined_list as (
                    select *,coalesce(array_length("parentPath", 1),0) as len
                    from venue_combined_list_without_sort
                    ${venueCombinedListSort}
                ),
                org_view as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                    from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                    ${orgWhereClauseLocal}
                ),
                required_org_venue as (
                    select distinct "orgId" as org_id, org.parent_path as "parentPath", array_append(org.parent_path, org_id) as parent_arr
                    from venue_view
                    left join "Organization" org on (venue_view."orgId" = org.org_id)
                ),
                _required_org1 as (
                    select parent_list.org_id
                    from (
                            select distinct _org_id as org_id from org_view, unnest("parentPath")  _org_id
                    ) as parent_list
                    left join org_view
                    on(parent_list.org_id = org_view."orgId")
                    left join "Organization" org on (parent_list.org_id = org.org_id)
                    where org_view."orgId" is null ${orgTypeWhere}
                ),
                _required_org2 as (
                    SELECT DISTINCT unnested_values.org_id
                    FROM (
                        SELECT DISTINCT UNNEST(parent_arr) AS org_id
                        FROM required_org_venue
                    ) AS unnested_values
                    LEFT JOIN "Organization" org
                    ON unnested_values.org_id = org.org_id
                    where org.org_type_id != 1 ${orgTypeWhere}
                ),
                required_org as (
                    select org_id from _required_org1 where org_id not in (select "orgId" from org_view)
                    union
                    select org_id from _required_org2 where org_id not in (select "orgId" from org_view)
                ),
                prefix_org_list as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                    from "Organization" org ${Array.from(orgPrefixJoinClauseSet).join('\n')}
                    where org.org_id in (select org_id from required_org) and org.is_active = true
                ),
                org_combined_list_without_sort as (
                    select org_view.*, ${orgHighlighted}
                    from org_view
                    union all
                    select prefix_org_list.*, ${prefixOrgHighlighted}
                    from prefix_org_list
                ),
                ${midQuery}
                `
            }
            orgColumnsSet.add('highlighted')
            venueColumnsSet.add('highlighted')
        }

        // Path B: Shasta or MSP, no filter → flat top-level list
        else if (orgType == 1 || orgType == 2) {
            orgColumnsSetDesc.set(`leafNode`, `case when org_type_id = 2 then org.leaf_node else false end as "leafNode"`)
            mainQuery =
                `
                ${orgCTE}
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                ${orgWhereClause}
                ${orgOrderByClause}
                limit ${limit} offset ${offset}
            `
        }

        // Path C: Business, no filter → org + venue UNION
        else if (orgType == 3) {
            venueCTESet.delete('alert')
            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},` : ''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},` : ''}`

            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields: string[] = fieldsRes.orgFields
            let venueFields: string[] = fieldsRes.venueFields

            mainQuery =
                `
                with recursive
                ${cte}
                org_view as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                    from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                    ${orgWhereClause}
                    ${orgOrderByClause}
                ),
                venue_view as (
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')}
                    from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
                    ${venueWhereClause}
                    ${venueOrderByClause}
                ),
                union_view as (
                    select ${venueFields.join(',')} from venue_view
                    union all
                    select ${orgFields.join(',')} from org_view
                )
                select * from union_view
                limit ${limit} offset ${offset}

                `
        }

        // ── 8. Execute + parallel API enrichment + hierarchy build ────────────
        if (mainQuery) {
            if (columns?.includes('traffic')) traffic = true
            if (columns?.includes('clients')) clients = true
            if (columns?.includes('proposedamt')) proposedAmt = true
            if (columns?.includes('proposedsubscription')) proposedSubscription = true
            if (columns?.includes('connectivity')) getCloudConnectivity = true
            if (columns?.includes('tasks')) getTasks = true
            if (columns?.includes('reboottrend')) getRebootTrend = true
            if (columns?.includes('clientscount')) getClientsCount = true

            let result = await this.dataSource.execute(mainQuery)
            if (!result.length) return []

            if (getCurrentOrg) {
                let currentOrgRes = await this.orgListUtil.getCurrentOrgDataAlarmDashboard({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet, columns, orgCTESetDesc, getAlarms, viewType})
                let foundOrgs = false
                let i = 0
                for (i; i < result.length; i++) {
                    if (result[i].venueId == null) {
                        result.splice(i, 0, currentOrgRes[0])
                        foundOrgs = true
                        break;
                    }
                }
                if (!foundOrgs) {
                    result.splice(i, 0, currentOrgRes[0])
                }
            }

            const fetchIdsRes = this.orgListUtil.fetchOrgVenueIds(result)
            const venueIds = fetchIdsRes?.venueIdArr
            const orgIds = fetchIdsRes?.orgIdArr

            let [venueTrafficRes, venueClientRes, orgTrafficRes, orgClientsRes, orgTicketRes, venueTicketRes, orgBillingRes, venueBillingRes, orgOnlineVenueRes, venueOnlineVenueRes, orgOptCountZoneRes, venueOptCountZoneRes, orgCloudConnectivityRes, venueCloudConnectivityRes, orgTasksRes, venueTasksRes, venueRebootTrendRes, orgClientsCountRes, venueClientsCountRes]: any = await Promise.all([
                traffic && venueIds.length ? this.graphService.getTrafficForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset, true) : Promise.resolve({}),
                clients && venueIds.length ? this.graphService.getClientsForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset, true) : Promise.resolve({}),
                traffic && orgIds.length ? this.graphService.getTrafficForOrgs(orgIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients && orgIds.length ? this.graphService.getClientsForOrgs(orgIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                ticket && orgIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/orglist/count?orgIds=${orgIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                ticket && venueIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                (proposedAmt || proposedSubscription) && orgIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/orglist/proposal/count?orgIds=${orgIds?.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                (proposedAmt || proposedSubscription) && venueIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/venues/proposal/count?venueIds=${venueIds?.join(',')}&proposalFilter=proposedSubscription`}) : Promise.resolve({ data: null, error: null }),
                getOnlineVenueCount && orgIds.length  ? await this.orgListUtil.getOnlineVenueCount(orgIds, 'org') : Promise.resolve({}),
                getOnlineVenueCount && venueIds.length  ? await this.orgListUtil.getOnlineVenueCount(venueIds, 'venue') : Promise.resolve({}),
                (getOptCount || getZone) && orgIds.length ? await this.orgListUtil.getOptCount(orgIds, 'org', {getOptCount, getZone}) : Promise.resolve({}),
                (getOptCount || getZone) && venueIds.length ? await this.orgListUtil.getOptCount(venueIds, 'venue', {getOptCount, getZone}) : Promise.resolve({}),
                getCloudConnectivity && orgIds.length ? await this.graphService.getCloudConnectivityForOrgs(orgIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                getCloudConnectivity && venueIds.length ? await this.graphService.getCloudConnectivityForVenues(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                getTasks && orgIds.length ? await this.orgListUtil.getTasksCount(orgIds, 'org') : Promise.resolve({}),
                getTasks && venueIds.length ? await this.orgListUtil.getTasksCount(venueIds, 'venue') : Promise.resolve({}),
                getRebootTrend && venueIds.length ? this.graphService.getRebootTrendForVenues(venueIds, startDateReboot, endDateReboot, timezoneOffset, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false) : Promise.resolve({}),
                getClientsCount && orgIds.length ? this.graphService.getClientsCountForOrgs(orgIds) : Promise.resolve({}),
                getClientsCount && venueIds.length ? this.graphService.getClientsCountForVenues(venueIds) : Promise.resolve({})
            ]);

            result = result.map((it: any) => {
                if (it.venueId) {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(venueColumnsSet.keys()), false))
                } else {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(orgColumnsSet.keys()), false))
                }
            })
            result = await this.orgListUtil.fetchOrgData(result, {traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend, getClientsCount}, venueTrafficRes, venueClientRes, orgTrafficRes, orgClientsRes, orgTicketRes?.data, venueTicketRes?.data, orgBillingRes?.data, venueBillingRes?.data, allowedVenue, orgOnlineVenueRes, venueOnlineVenueRes, orgOptCountZoneRes, venueOptCountZoneRes, orgCloudConnectivityRes, venueCloudConnectivityRes, orgTasksRes, venueTasksRes, venueRebootTrendRes, orgClientsCountRes, venueClientsCountRes)

            if (buildHierarchy) {
                let res: any
                if (isShasta || isMSPView || getCurrentOrg || isBusiness) {
                    if (getCurrentOrg == true) {
                        level = level - 1
                        // Only flatten (orgId=0) for leaf businesses with no sub-business orgs;
                        // when sub-businesses exist (orgIds > 1), keep orgId so buildHierarchy nests them correctly
                        if (isBusiness && venueIds.length && orgIds.length <= 1) orgId = 0
                    }
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                } else {
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:false})
                }
                return res
            } else return result
        }
        else return []
    }
}

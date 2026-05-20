import { BindingScope, inject, injectable } from "@loopback/core"
import { BaseLogger } from "../../../logging"
import { DbDataSource } from "../../../datasources"
import { AuthenticationBindings } from "@loopback/authentication"
import { GraphService } from "../.."
import { OrgFieldSelector, OrgFilterGrid, OrgUtilGrid } from "."
import { APIClient, APIClientBindings } from "../../../components"

interface OrgListParams {
    orgId: number
    offset: number
    limit: number
    filter: string
    viewType: string
    response: string
    columns: string
    exportData: boolean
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
    allowedVenue: any
    traverseVenues: boolean
    isShasta: boolean
    isMSP: boolean
    isSubMSP: boolean
    isBusiness: boolean
    isMSPView: boolean
    orgWhereClauseSet: Set<string>
    venueWhereClauseSet: Set<string>
    getCurrentOrg: boolean
    getCloudConnectivity: boolean
    startDate: string
    endDate: string
    getTasks: boolean
    requiredVenueIds: Number[]
    getRebootTrend: boolean
    startDateReboot: string
    endDateReboot: string
    getClientsCount: boolean
}

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgMain extends BaseLogger {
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
     * Builds the Issues-filter CTE block that identifies which orgs have open
     * alarms and expands parent paths to include intermediate orgs.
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
     * Configures column sets, join arrays based on the requested
     * viewType, columns, and org context.
     *
     * Mutates (in-place): orgColumnsSet, venueColumnsSet
     * Returns: orgJoinClauseSet, venueJoinClauseSet, and boolean feature flags
     */
    private _configureColumnsAndJoins(p: {
        orgType: number | undefined
        isMSPView: boolean
        viewType: string
        columns: string
        orgColumnsSet: Set<string>
        venueColumnsSet: Set<string>
        orgJoinClauseSet: string[]
        venueJoinClauseSet: string[]
    }): {
        getOnlineVenueCount: boolean
        getOptCount: boolean
        getZone: boolean
        ticket: boolean
    } {
        const { orgType, isMSPView, viewType, columns,
                orgColumnsSet, venueColumnsSet, orgJoinClauseSet, venueJoinClauseSet } = p

        let getOnlineVenueCount = false
        let getOptCount = false
        let getZone = false
        let ticket = false

        // ── Joins (use pre-aggregated CTEs instead of costly ANY(array) joins) ──
        if(viewType == 'Network' || (viewType == 'Business' && (columns?.includes('infrastructure')))) {
            orgJoinClauseSet.push(`left join infra_org_agg i ON i.root_org_id = org.org_id`)
            venueJoinClauseSet.push(`left join infra_venue_agg iv ON iv.root_venue_id = venue.venue_id`)
        }
        if(columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('venue') || columns?.includes('designsites')) {
            orgJoinClauseSet.push(`left join venue_org_agg v ON v.root_org_id = org.org_id`)
        }
        // ── Column selectors ──────────────────────────────────────────────────
        if (orgType == 2 || (orgType == 1 && isMSPView) || orgType == 3) {
            if(columns?.includes('state')) {
              orgColumnsSet.add('orgState')
              venueColumnsSet.add('venueState')
            }
            if(columns?.includes('infrastructure')) {
                orgColumnsSet.add(`onlineInfras`)
                orgColumnsSet.add(`totalInfras`)
                venueColumnsSet.add(`onlineInfras`)
                venueColumnsSet.add(`totalInfras`)
            }
            if(columns?.includes('uptime')) {
                orgColumnsSet.add(`uptimeReported`)
                venueColumnsSet.add(`uptimeReported`)
                orgColumnsSet.add(`realInfras`)
                venueColumnsSet.add(`realInfras`)
            }
            if(columns?.includes('venue')) {
                orgColumnsSet.add(`totalVenue`)
                venueColumnsSet.add(`totalVenue`)
                getOnlineVenueCount = true
            }
            if(columns?.includes('operations')) {
                getOptCount = true
            }
            if(columns?.includes('country')) {
                orgColumnsSet.add('country')
                venueColumnsSet.add('country')
            }
            if(columns?.includes('livesites')) {
                orgColumnsSet.add(`liveSites`)
            }
            if(columns?.includes('deploymentsites')) {
                orgColumnsSet.add(`deploymentSites`)
            }
            if(columns?.includes('designsites')) {
                orgColumnsSet.add(`designSites`)
            }
            if(columns?.includes('orgaddress')) {
                orgColumnsSet.add('orgAddress')
            }
            if(columns?.includes('venueaddress')) {
                venueColumnsSet.add('venueAddress')
            }
            if(columns?.includes('createdat')) {
                orgColumnsSet.add('createdAt')
                venueColumnsSet.add('createdAt')
            }
            if(columns?.includes('notes')) {
                orgColumnsSet.add('notes')
                venueColumnsSet.add('venueNotes')
            }
            switch(viewType) {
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

        // ── Zone from separate DB call ────────────────────────────────────────
        if(viewType == 'Network' || (viewType == 'Business' && columns?.includes('operations'))) {
            getZone = true
        }

        return { getOnlineVenueCount, getOptCount, getZone, ticket }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Main
    // ─────────────────────────────────────────────────────────────────────────

    async getMainOrgList(params: OrgListParams) {
        let {orgId, offset, limit, filter, viewType, response, columns, exportData, timezoneOffset, orderBy, order, search, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, buildHierarchy, orgType, level, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, orgWhereClauseSet, venueWhereClauseSet, getCurrentOrg, getCloudConnectivity, startDate, endDate, getTasks, requiredVenueIds, getRebootTrend, startDateReboot, endDateReboot, getClientsCount } = params

        // ── 1. Setup: CTE registries, column sets, order-by maps ──────────────
        const orgCTESet: Set<string> = new Set()
        const orgCTESetDesc:  Map<string, string> = new Map([
            ['alert', `alert as (
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open' and alert_type = 'alarm'
            )`],
            [
                'org_list',
                `org_list AS (select unnest(${isMSP || isSubMSP || isBusiness ? 'children' : 'array_append(children, org_id)'}) as org_id from "Organization" where org_id = ${orgId} and is_active = true)`
            ],
            [`null_orgs`,`null_orgs as (
                select null::int as org_id
            )`],
            [
                'org_scope',
                `org_scope AS (
                    SELECT ol.org_id AS root_org_id, ol.org_id AS target_org_id
                    FROM org_list ol
                    JOIN "Organization" o ON o.org_id = ol.org_id
                    WHERE o.is_active = true AND o.org_type_id <> 4

                    UNION ALL

                    SELECT s.root_org_id, c.org_id AS target_org_id
                    FROM org_scope s
                    JOIN "Organization" c
                    ON c.parent_org_id = s.target_org_id
                    AND c.is_active = true
                    AND c.org_type_id <> 4
                )`
            ],
            [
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
                    JOIN infra_base i ON i.org_id = s.target_org_id
                    GROUP BY s.root_org_id
                )`
            ],
            [
                'venue_org_agg',
                `venue_org_agg AS (
                    SELECT s.root_org_id,
                        COUNT(DISTINCT v.venue_id)::int AS "totalVenue",
                        COUNT(DISTINCT v.venue_id) FILTER (WHERE v.state = 4 AND v.venue_type = 1)::int AS "liveSites",
                        COUNT(DISTINCT v.venue_id) FILTER (WHERE v.state = 1 AND v.venue_type = 1)::int AS "deploymentSites",
                        COUNT(DISTINCT v.venue_id) FILTER (WHERE v.state = 2 AND v.venue_type = 1)::int AS "designSites"
                    FROM org_scope s
                    JOIN "Venue" v ON v.org_id = s.target_org_id AND v.is_active = true
                    GROUP BY s.root_org_id
                )`
            ]
        ])

        const venueCTESet: Set<string> = new Set()

        let orgColumnsSet = this.orgFieldSelector.orgColumnsSet
        let orgColumnsSetDesc = this.orgFieldSelector.orgColumnsSetDesc
        let venueColumnsSet = this.orgFieldSelector.venueColumnsSet
        let venueColumnsSetDesc = this.orgFieldSelector.venueColumnsSetDesc

        // Override column descriptors to use pre-aggregated CTEs (infra_org_agg, infra_venue_agg)
        orgColumnsSetDesc.set('onlineInfras', `COALESCE(i."onlineInfras", 0) AS "onlineInfras"`)
        orgColumnsSetDesc.set('totalInfras', `COALESCE(i."totalInfras", 0) AS "totalInfras"`)
        orgColumnsSetDesc.set('offlineAP', `COALESCE(i."offlineAP", 0) AS "offlineAP"`)
        orgColumnsSetDesc.set('apCount', `COALESCE(i."apCount", 0) AS "apCount"`)
        orgColumnsSetDesc.set('offlineSwitch', `COALESCE(i."offlineSwitch", 0) AS "offlineSwitch"`)
        orgColumnsSetDesc.set('switchCount', `COALESCE(i."switchCount", 0) AS "switchCount"`)
        orgColumnsSetDesc.set('uptimeReported', `COALESCE(i."uptimeReported", 0) AS "uptimeReported"`)
        orgColumnsSetDesc.set('realInfras', `i."realInfras" AS "realInfras"`)
        orgColumnsSetDesc.set('totalVenue', `COALESCE(v."totalVenue", 0) AS "totalVenue"`)
        orgColumnsSetDesc.set('liveSites', `COALESCE(v."liveSites", 0) AS "liveSites"`)
        orgColumnsSetDesc.set('deploymentSites', `COALESCE(v."deploymentSites", 0) AS "deploymentSites"`)
        orgColumnsSetDesc.set('designSites', `COALESCE(v."designSites", 0) AS "designSites"`)

        venueColumnsSetDesc.set('onlineInfras', `COALESCE(iv."onlineInfras", 0) AS "onlineInfras"`)
        venueColumnsSetDesc.set('totalInfras', `COALESCE(iv."totalInfras", 0) AS "totalInfras"`)
        venueColumnsSetDesc.set('offlineAP', `COALESCE(iv."offlineAP", 0) AS "offlineAP"`)
        venueColumnsSetDesc.set('apCount', `COALESCE(iv."apCount", 0) AS "apCount"`)
        venueColumnsSetDesc.set('offlineSwitch', `COALESCE(iv."offlineSwitch", 0) AS "offlineSwitch"`)
        venueColumnsSetDesc.set('switchCount', `COALESCE(iv."switchCount", 0) AS "switchCount"`)
        venueColumnsSetDesc.set('uptimeReported', `COALESCE(iv."uptimeReported", 0) AS "uptimeReported"`)
        venueColumnsSetDesc.set('realInfras', `iv."realInfras" AS "realInfras"`)
        let orgOrderBySet: Set<string> = new Set([orderBy])
        let venueOrderBySet: Set<string> = new Set([orderBy])
        let orgOrderBySetDesc = await this.orgFieldSelector.getOrgOrderBy(order)
        let venueOrderBySetDesc = await this.orgFieldSelector.getVenueOrderBy(order)

        // ── 2. State filter (adds to orgWhereClauseSet, marks isFilter) ───────
        let stateFilterQuery = ''
        if(state) {
            const stateFilterArray = await Util.toArray(state, true)
            stateFilterQuery = `org.state in (${stateFilterArray.map((it:any) => it).join(',')})`
            orgWhereClauseSet.add(stateFilterQuery)
            isFilter = true
        }

        let isSearchorFilter = search || isFilter || (filter != 'All' && response == 'Tree') || requiredVenueIds.length > 0 ? true : false

        // Venue leafNode should always be true in main org list
        venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)

        // ── 3. Alarm CTE construction (only used by Issues filter) ────────────
        const findTopLevel = isShasta && !isSearchorFilter && !exportData ?
        `where coalesce(array_length("parentPath", 1),0) = 1 ` : ''

        const alarmCTE = this._buildAlarmCTE({ orgId, filter, findTopLevel })
        orgCTESetDesc.set('getAlarms', alarmCTE)

        // ── 4. Column & join configuration ────────────────────────────────────
        let venueState = !isSearchorFilter ? `and venue_type = 1` : ''

        // Roll up alerts to parent site venue when in MSP view or no filter active
        let venueCTEalertJoin = isMSPView || filter == 'All' || search ? `((alert.venue_id = site_view.venue_id or alert.venue_id = any(site_view.children) or site_view.venue_id = any(alert.affected_venues) or (site_view.children && alert.affected_venues)))` : `(alert.venue_id = site_view.venue_id or site_view.venue_id = any(alert.affected_venues))`

        // In a business org, show only current org's venues unless search/filter is active
        let getVenuesBusiness = isSearchorFilter || exportData ?
        `select unnest(org_id) from org_venue_list` : `${orgId}`

        let venueCTESetDesc = await this.orgFieldSelector.getVenueCTESetDesc({venueCTEalertJoin, filter, orgId, getVenuesBusiness, venueState, isMSPView})

        let orgJoinClauseSet: string[] = []
        let venueJoinClauseSet: string[] = []

        const colResult = this._configureColumnsAndJoins({
            viewType, columns, orgType, isMSPView,
            orgColumnsSet, venueColumnsSet, orgJoinClauseSet, venueJoinClauseSet
        })
        getOnlineVenueCount = colResult.getOnlineVenueCount || getOnlineVenueCount
        getOptCount = colResult.getOptCount || getOptCount
        getZone = colResult.getZone || getZone
        ticket = colResult.ticket || ticket

        // Save column-only joins before filter dispatch mutates orgJoinClauseSet
        // (getCurrentOrgData builds its own CTEs and must not see filter-specific joins like offline_org_list)
        const orgJoinClauseSetForCurrentOrg = [...orgJoinClauseSet]

        // ── 5. Filter dispatch: All / Issues / Offline ────────────────────────
        if(filter == 'All') {
            venueWhereClauseSet.add(`venue.parent_venue_id is null`)
            if(isMSPView) venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)
            if(isShasta) {
                orgCTESet.add(`
                    org_list as (
                        select unnest(children) org_id from "Organization" where org_id = ${orgId} and is_active = true
                    )
                `)

                // If shasta, not search, only view MSPs
                if(!isSearchorFilter) orgWhereClauseSet.add(`parent_org_id = ${orgId}`)
                orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
            }
            else {
                // If venueIds are provided, add them to the where clause, for PO
                if(requiredVenueIds.length > 0) {
                    venueWhereClauseSet.add(`venue.venue_id in (${requiredVenueIds.join(',')})`)
                    orgWhereClauseSet.add(`org.org_id in (select org_id from null_orgs)`)
                    orgCTESet.add('null_orgs')
                    orgCTESet.add('org_list') // needed for venue WHERE clause

                } else { // For normal org list
                    orgWhereClauseSet.add(`org.org_id in (select org_id from org_list)`)
                }

                // If no search, only show 1 level below orgs
                if(!isSearchorFilter) orgWhereClauseSet.add(`parent_org_id = ${orgId}`)
            }

            if(isSearchorFilter || exportData) {
                if(orgType == 3) {
                    venueWhereClauseSet.add(`(venue.org_id in (select org_id from org_list) or venue.org_id = ${orgId}) and venue.is_active = true`)
                } else {
                    venueWhereClauseSet.add(`venue.org_id in (select org_id from org_list) and venue.is_active = true`)
                }
            } else venueWhereClauseSet.add(`venue.org_id = ${orgId} and venue.is_active = true`)

        }
        else if(filter == 'Issues') {
            orgCTESet.add('alert')
            orgCTESet.add('getAlarms')
            orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
            orgColumnsSetDesc.set('leafNode', `false as "leafNode"`)

            venueCTESet.add('alert')
            venueCTESet.add('getAlarmsVenue')
            venueJoinClauseSet.unshift(`inner join venue_list vl on venue.venue_id = vl.venue_id`)
        }
        else if(filter == 'Offline') {

            orgCTESet.add(
                `offline_org_view as (
                    select unnest(array_append(children, ${orgId})) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                ),
                org_list as (
                    select org_id from offline_org_view
                ),
                offline_org_list as (
                    select distinct infra."org_id" :: integer, infra."venue_id"::integer
                    from "Infrastructure" infra
                    join offline_org_view org ON infra."org_id" = org."org_id"
                    where infra."status" = 'disconnected' and is_active = true and enabled = true
                    and infra."org_id" NOT IN (
                        select distinct "org_id"
                        from "Infrastructure"
                        where "status" = 'connected' and is_active = true
                    )
                )`)

            orgColumnsSetDesc.set('leafNode', `false as "leafNode"`)
            orgJoinClauseSet.unshift(`inner join (select distinct org_id from offline_org_list) ol on org.org_id = ol.org_id`)

            venueJoinClauseSet.unshift(`inner join venue_list vl on venue.venue_id = vl.venue_id`)
            venueCTESet.add(
                `
                venue_list as (
                    select venue.venue_id from offline_org_list left join "Venue" venue on (venue.venue_id = offline_org_list.venue_id or offline_org_list.venue_id = any(venue.children)) where venue.is_active = true ${venueState}
                )
                `
            )
        }

        // ── 5b. Register pre-aggregated CTEs (after filter ensures org_list exists) ──
        // org-side: org_scope + aggregation CTEs
        if (filter != 'Issues') {
            // For All/non-isShasta, register org_list from orgCTESetDesc (isShasta/Offline already define org_list inline)
            if (filter == 'All' && !isShasta && requiredVenueIds.length == 0) {
                orgCTESet.add('org_list')
            }
            // Add org_scope for All (both isShasta and non-isShasta) and Offline
            if (filter == 'All' || filter == 'Offline') {
                orgCTESet.add('org_scope')
            }
        }
        // infra pre-aggregation
        if (viewType == 'Network' || (viewType == 'Business' && columns?.includes('infrastructure'))) {
            orgCTESet.add('infra_base')
            orgCTESet.add('infra_org_agg')
        }
        // venue pre-aggregation
        if (columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('designsites')) {
            orgCTESet.add('venue_org_agg')
        }

        // venue-side: site_view source + pre-aggregated CTEs
        if (filter != 'Issues') {
            venueCTESet.add('getVenuesUnderOrg')
        }
        venueCTESet.add('venue_scope')
        if (viewType == 'Network' || (viewType == 'Business' && columns?.includes('infrastructure'))) {
            venueCTESet.add('infra_venue_agg')
        }
        // ── 6. Assemble CTE + where + order-by strings ───────────────────────
        let orgCTE = orgCTESet.size > 0 ? `with recursive ${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')} ` : ''
        let orgWhereClause = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''
        let orgOrderByClause = orgOrderBySet.size > 0 ? `order by ${orgOrderBySetDesc.get(orderBy)}` :''
        let venueOrderByClause = venueOrderBySet.size > 0 ? `order by ${venueOrderBySetDesc.get(orderBy)}` :''

        // ── 7. Query dispatch ─────────────────────────────────────────────────
        let mainQuery = ''

        // Special case: caller only wants the current org header row
        if(getCurrentOrg && !isSearchorFilter && !exportData) {
            let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet: orgJoinClauseSetForCurrentOrg, columns, orgCTESetDesc, traffic, clients, ticket, proposedAmt, proposedSubscription, getOptCount, getZone, timezoneOffset, startDate, endDate, viewType})
            return currentOrgRes
        }

        // Path A: search / filter / export → hierarchical query
        if (isSearchorFilter || exportData) {
            buildHierarchy = true

            let prefixOrgHighlited = `true as highlighted`
            let orgHighlighted = `true as highlighted`

            orgColumnsSet.add('parentPath')
            venueColumnsSet.add('parentPath')

            // Changes to do if view is MSP or org has a sub business
            if(isMSPView) {
                venueWhereClauseSet.add('venue.venue_type = 1')
            }

            // Set Order By
            orgOrderBySetDesc.set('name',`lower("orgName") ${order}`)

            venueOrderBySetDesc.set('name',`lower("venueName") ${order}`)
            venueOrderBySetDesc.set('designsites', `lower("venueName") ${order}`)
            venueOrderBySetDesc.set('deploymentsites', `lower("venueName") ${order}`)

            // Venue combined list sort
            let venueCombinedListSort = `order by len asc, ${venueOrderBySetDesc.get(orderBy)}`

            // Remove CTE keys from venueCTESet that already exist in orgCTESet to avoid duplicate WITH clause names
            for (const key of orgCTESet) { venueCTESet.delete(key) }

            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},`:''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},`:''}`
            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields:string[] =fieldsRes.orgFields
            let venueFields:string[] = fieldsRes.venueFields

            // Prefix joins pull in ancestor orgs/venues that aren't matched
            // directly but are needed to build the complete hierarchy tree
            let orgPrefixJoinClauseSet: string[] = []
            let venuePrefixJoinClauseSet: string[] = []

            // Infra
            if(viewType == 'Network' || (viewType == 'Business' && (columns?.includes('infrastructure')))) {
                orgPrefixJoinClauseSet.push(`LEFT JOIN infra_org_agg i ON i.root_org_id = org.org_id`)
                venuePrefixJoinClauseSet.push(`left join infra_venue_agg iv ON iv.root_venue_id = venue.venue_id`)
            }

            // Venue
            if(columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('venue') || columns?.includes('designsites')){
                orgPrefixJoinClauseSet.push(`LEFT JOIN venue_org_agg v ON v.root_org_id = org.org_id`)
            }

            // Return Highlighted Field
            orgFields.push('highlighted')
            venueFields.push('highlighted')

            orgOrderBySetDesc.set('country', `country ${order}`)
            venueOrderBySetDesc.set('country', `country ${order}`)

            if(search) {

                let orgSearchSet: Set<string> = new Set([`org.display_name ilike '%${search}%'`])
                let venueSearchSet: Set<string> = new Set([`venue.name ilike '%${search}%'`])
                if(columns?.includes('notes')) {
                    orgSearchSet.add(`org.notes ilike '%${search}%'`)
                    venueSearchSet.add(`venue.venue_notes ilike '%${search}%'`)
                }

                orgColumnsSetDesc.set(`leafNode`,`case when org_type_id = 3 then false else org.leaf_node end as "leafNode"`)

                //Build Org Search for where clause
                orgWhereClauseSet.add(
                    `
                    (
                        ${Array.from(orgSearchSet).join(' or \n')}
                    )
                `
                )

                //Build Venue Search for where clause
                venueWhereClauseSet.add(
                    `
                    (
                        ${Array.from(venueSearchSet).join(' or \n')}
                    )
                    `
                )
            }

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

            // In search, find all above req orgs if shasta else only uptill business orgs
            let orgTypeWhere = isShasta ? `and (org_type_id = 2 or org_type_id = 3)` : isMSP || isSubMSP ? `and (org_type_id = 2 or org_type_id = 3) and array_length(org.parent_path,1) > ${level - 1}` : isBusiness ? `and org_type_id = 3 and array_length(org.parent_path,1) > ${level - 1}` : `and org_type_id = 3`

            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            let orgWhereClause = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''

            let queryParams = {orgId, limit, offset, isShasta, cte, venueColumnsSet, venueColumnsSetDesc, venueJoinClauseSet, venuePrefixJoinClauseSet, venueWhereClause,
                venueOrderBySetDesc, orderBy, order, orgTypeWhere, orgColumnsSet, orgColumnsSetDesc, orgPrefixJoinClauseSet, orgOrderBySetDesc, venueFields, orgFields, midQuery, orgWhereClause, orgJoinClauseSet, orgHighlighted, orgType, venueCombinedListSort}

            if (!search && state) {
                mainQuery = await this.orgFilterGrid.getOrgStateQuery(queryParams)
            }
            else {
                mainQuery = `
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
                    ${orgWhereClause}
                ),
                required_org_venue as (
                    select distinct "orgId" as org_id, org.parent_path as "parentPath", array_append(org.parent_path, org_id) as parent_arr
                    from venue_view
                    left join "Organization" org on (venue_view."orgId" = org.org_id) ${stateFilterQuery.length > 0 ? `and ${stateFilterQuery}` : ''}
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
                    select prefix_org_list.*, ${prefixOrgHighlited}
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
            // orgColumnsSetDesc.set(`leafNode`, `case when org_type_id = 2 then org.leaf_node else false end as "leafNode"`)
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
            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            // Remove CTE keys from venueCTESet that already exist in orgCTESet to avoid duplicate WITH clause names
            for (const key of orgCTESet) { venueCTESet.delete(key) }
            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},`:''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},`:''}`

            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields:string[] =fieldsRes.orgFields
            let venueFields:string[] = fieldsRes.venueFields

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
        if(mainQuery) {
            if(columns?.includes('traffic')) traffic = true
            if(columns?.includes('clients')) clients = true
            if(columns?.includes('proposedamt')) proposedAmt = true
            if(columns?.includes('proposedsubscription')) proposedSubscription = true
            if(columns?.includes('connectivity')) getCloudConnectivity = true
            if(columns?.includes('tasks')) getTasks = true
            if(columns?.includes('reboottrend')) getRebootTrend = true
            if(columns?.includes('clientscount')) getClientsCount = true

            let result = await this.dataSource.execute(mainQuery)

            // If no result found and getCurrentOrg is false return []
            if(!result.length && !getCurrentOrg) return []

            if(getCurrentOrg) {
                let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet: orgJoinClauseSetForCurrentOrg, columns, orgCTESetDesc, viewType})
                let foundOrgs = false
                let i = 0
                for(i; i<result.length; i++){
                    if(result[i].venueId == null) {
                        result.splice(i, 0, currentOrgRes[0])
                        foundOrgs = true
                        break;
                    }
                }

                if(!foundOrgs){
                    result.splice(i, 0, currentOrgRes[0]) // if only venues are in the response then add org at last of the array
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

            result = result?.map((it: any) => {
                if (it.venueId) {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(venueColumnsSet.keys()), false))
                } else {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(orgColumnsSet.keys()), false))
                }
            })

            result = await this.orgListUtil.fetchOrgData(result, {traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend, getClientsCount}, venueTrafficRes, venueClientRes, orgTrafficRes, orgClientsRes, orgTicketRes?.data, venueTicketRes?.data, orgBillingRes?.data, venueBillingRes?.data, allowedVenue, orgOnlineVenueRes, venueOnlineVenueRes, orgOptCountZoneRes, venueOptCountZoneRes, orgCloudConnectivityRes, venueCloudConnectivityRes, orgTasksRes, venueTasksRes, venueRebootTrendRes, orgClientsCountRes, venueClientsCountRes)

            if(buildHierarchy) {
                let res: any
                if(isShasta || isMSPView || getCurrentOrg || isBusiness) {

                    if(getCurrentOrg == true) {
                        level = level-1
                        // Only flatten (orgId=0) for leaf businesses with no sub-business orgs;
                        // when sub-businesses exist (orgIds > 1), keep orgId so buildHierarchy nests them correctly
                        if(isBusiness && venueIds.length && orgIds.length <= 1) orgId = 0
                    }
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                }
                else {
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:false})
                }
                return res
            } else return result
        }
        else return []
    }

    async getOnlyOrgsList(params:any) {
        let {orgId, offset, limit, filter, getAlarms, viewType,response, columns, exportData, requiredOrderOrgs, orgViewRes, timezoneOffset, orderBy, order, search, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, orgRes, orgType, level, viewOrgId, leafNode, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, isLeafNodeBusView, getCurrentOrg} = params
        let buildHierarchy = false
        let query = ''
        let orgJoinClauseSet = []


        let orgColumnsSet = this.orgFieldSelector.orgColumnsSet
        orgColumnsSet.add('parentPath')

        let orgColumnsSetDesc = this.orgFieldSelector.orgColumnsSetDesc
        orgColumnsSetDesc.set('leafNode','leaf_node as "leafNode"')

        if(columns?.includes('orgaddress')) orgColumnsSet.add('orgAddress')
        if(columns?.includes('country')) orgColumnsSet.add('country')
        if(columns?.includes('infrastructure')) {
            orgColumnsSet.add(`onlineInfras`)
            orgColumnsSet.add(`totalInfras`)
            orgJoinClauseSet.push(`left join "Infrastructure" infra on ((org.org_id = infra.org_id or infra.org_id = any(org.children)) and infra.is_active = true)`)
        }
        if(columns?. includes('createdat')) orgColumnsSet.add('createdAt')

        let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, new Set([]))
        let orgFields:string[] =fieldsRes.orgFields

        let orgOrderBySet: Set<string> = new Set([orderBy])
        let orgOrderBySetDesc = await this.orgFieldSelector.getOrgOrderBy(order)

        if(getCurrentOrg && !search) {
            let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet, viewType})
            return currentOrgRes
        }
        if (search) {
            // Heirarchy code
            let orgTypeWhere = isShasta ? `and (org_type_id = 2 or org_type_id = 3)` : isMSP || isSubMSP ? `and (org_type_id = 2 or org_type_id = 3) and array_length(org.parent_path,1) > ${level - 1}` : isBusiness ? `and org_type_id = 3 and array_length(org.parent_path,1) > ${level - 1}` : `and org_type_id = 3`
            buildHierarchy = true
            orgFields.push('highlighted')
            orgOrderBySetDesc.set('name',`lower("orgName") ${order}`)

            query =
            `
            with org_list as (
                select children as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            org_view as (
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n') || ''}
                where org.org_id in (select unnest(org_id) from org_list)
                and display_name ilike '%${search}%'
                ${orgJoinClauseSet.length > 0 ? 'GROUP BY org.org_id' : ''}
            ),
            required_orgs as (
                select parent_list.org_id
                from (
                        select distinct _org_id as org_id from org_view, unnest("parentPath")  _org_id
                ) as parent_list
                left join org_view
                on(parent_list.org_id = org_view."orgId")
                left join "Organization" org on (parent_list.org_id = org.org_id)
                where org_view."orgId" is null ${orgTypeWhere}
            ),
            prefix_org_list as (
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                where org.org_id in (select org_id from required_orgs) and org.is_active = true
                ${orgJoinClauseSet.length > 0 ? 'GROUP BY org.org_id' : ''}
            ),
            org_combined_list_without_sort as (
                select org_view.*, true as highlighted
                from org_view
                union all
                select prefix_org_list.*, false as highlighted
                from prefix_org_list
            ),
            _org_combined_list as (
                select *,coalesce(array_length("parentPath", 1),0) as len
                from org_combined_list_without_sort
            ),
            org_list_limit as (
                select "orgId" as org_id from _org_combined_list where len = ${level} limit ${limit} offset ${offset}
            )
            select ${orgFields}
            from _org_combined_list
            join (select org_id from org_list_limit) unique_org
            on (_org_combined_list."orgId" = unique_org.org_id or
                unique_org.org_id = any(_org_combined_list."parentPath")
            )
            order by len asc, ${orgOrderBySetDesc.get(orderBy) ?? `lower("orgName") ${order}`}
            `

        } else {
            // Single Expand code
            orgColumnsSet.delete('parentPath')
            query =
            `
            select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
            from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
            where org.parent_org_id = ${orgId} and org.is_active = true and org.org_type_id != 4
            ${orgJoinClauseSet.length > 0 ? 'GROUP BY org.org_id' : ''}
            order by ${orgOrderBySetDesc.get(orderBy) ?? `lower(display_name) ${order}`}
            limit ${limit} offset ${offset}
            `
        }

        if(query) {
            let result = await this.dataSource.execute(query)
            // If no result found return []
            if(!result.length) return []
            if(buildHierarchy) {
                let res: any
                if(isShasta) {
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                } else {
                    res = isMSPView || !isLeafNodeBusView ? this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level}) : this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:false})
                }
                if(getCurrentOrg) {
                    let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet, viewType})
                    currentOrgRes[0]['children'] = res
                    return currentOrgRes[0]
                }
                return res
            } else return result
        } else return []
    }
}

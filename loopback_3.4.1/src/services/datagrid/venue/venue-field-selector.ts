import { injectable, BindingScope } from "@loopback/core";
import { BaseSelector } from "../utility";

@injectable({ scope: BindingScope.TRANSIENT })
export class VenueFieldSelector extends BaseSelector {
    constructor(
    ) {
        super();
    }

    VenueDefaultFields: string[] = ['venue_id', 'org_id', 'name', 'venue_type', 'leaf_node', 'parent_venue_id', 'parent_path'];

    VenueDefaultCountFields: string[] = ['all', 'issues', 'offline', 'online', 'not_initialized', 'not_installed', 'no_photos', 'not_validated'];

    VenueViewFieldsDesc: object = {
        'venue_id': 'venues.venue_id',
        'org_id': 'venues.org_id',
        'leaf_node': 'venues.leaf_node',
        'onlineinfras': `count(distinct infra_item_id) filter (where status = 'connected' and enabled = true)::integer as onlineinfras`,
        'offlineap': `count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 1 and enabled = true)::integer as offlineap`,
        'offlineswitch': `count(distinct infra_item_id) filter (where status = 'disconnected' and infra_category = 2 and enabled = true)::integer as offlineswitch`,
        'totalinfras': `count(distinct infra_item_id)::integer as totalinfras`,
        'ap_count': `count(distinct infra_item_id) filter (where infra_category = 1)::integer as ap_count`,
        'switch_count': `count(distinct infra_item_id) filter (where infra_category = 2)::integer as switch_count`,

        'ticket': `count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket`,
        'alarm': `count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm`,
        'notification': `count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification`,

        'zone': `case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`,

        'pendingtasks': `(count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as pendingtasks`,
        'totaltasks': `(count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as totaltasks`,
        'highlighted': `true as highlighted`,

        'uptime_reported': `coalesce(round(avg(uptime_reported::numeric) filter (where status = 'connected' and enabled = true) ,0)::double precision,0) as uptime_reported`,
        'real_infras': `bool_or(real_infra) as real_infras`,

        'exclude_billing': 'venues.exclude_billing',
        'created_at': 'max(venues.created_at) as created_at',
        'ap_models': `
        (
            select coalesce(
                jsonb_agg(
                    jsonb_build_object(
                        'infraType', t.infra_type,
                        'infraTypeId', t.infra_type_id,
                        'apCounts', t.ap_count
                    )
                    order by t.infra_type
                ),
                '[]'::jsonb
            )
            from (
                select 
                    i.infra_type,
                    i.infra_type_id,
                    count(*) as ap_count
                from infra_cte i
                where 
                    i.infra_category = 1
                    and (
                        i.venue_id = venues.venue_id
                        or i.venue_id = any(venues.children)
                    )
                group by i.infra_type, i.infra_type_id
            ) t
        ) as ap_models
        `   }

    VenueSelectFieldsDesc: object = {
        'venue_id': 'venue_id as "venueId"',
        'org_id': 'org_id as "orgId"',
        'name': 'name as "venueName"',
        'venue_type': 'venue_type as "venueType"',
        'leaf_node': 'leaf_node as "leafNode"',
        'parent_venue_id': 'parent_venue_id as "parentVenueId"',
        'parent_path': 'parent_path as "parentPath"',

        'onlineinfras': 'onlineinfras as "onlineInfras"',
        'ap_count': 'ap_count as "apCount"',
        'switch_count': 'switch_count as "switchCount"',
        'totalinfras': 'totalinfras as "totalInfras"',
        'offlineswitch': 'offlineswitch as "offlineSwitch"',
        'offlineap': 'offlineap as "offlineAP"',
        'ticket': 'ticket as "optTicketCount"',
        'alarm': 'alarm as "optAlarmCount"',
        'notification': 'notification as "optScheduleCount"',
        'pendingtasks': 'pendingtasks as "pendingTasks"',
        'totaltasks': 'totaltasks as "totalTasks"',
        'uptime_reported': 'uptime_reported as "uptimeReported"',
        'real_infras': 'real_infras as "realInfras"',
        'exclude_billing': 'exclude_billing as "excludeBilling"',
        'created_at': 'created_at as "createdAt"',
        'ap_models': 'ap_models as "apModels"'
    }


    getOptQueryForVenues(venueIds: number[] = []): string {
        if (venueIds.length === 0) {
            return '';
        }
        return `with alert as (
                        select id, venue_id, affected_venues, infra_id, affected_infras, alert_type,alert_impact from alerts where alert_status = 'open'
                    )
                select venues.venue_id as "venueId",
                count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as "optTicketCount",
                count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as "optAlarmCount",
                count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as "optScheduleCount",
                case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then 'RED_ZONE' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then 'ORANGE_ZONE' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then 'YELLOW_ZONE' else 'GREEN_ZONE' end end end zone


                from "Venue" venues
                left join alert on
                                (alert.venue_id = venues.venue_id or alert.venue_id = any(venues.children) or venues.venue_id = any(alert.affected_venues) or ((venues.children) && (alert.affected_venues)))

				where venues.venue_id in (${venueIds.join(',')}) and is_active = true
				group by venues.venue_id

					`;
    }

}
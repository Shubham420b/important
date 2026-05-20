import { injectable, BindingScope } from "@loopback/core";

@injectable({ scope: BindingScope.SINGLETON })
export class VenueGraphQueryBuilder {

    getUptimeTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    )
                
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime)*100/(60*30) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (
                    select venue_id from venue_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2)::INT end,0) as avg_uptime from (
                    select avg(avg_uptime)*100/(60*30) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    ), 
                    res as(
                    select
                    avg(avg_uptime)*100/(2*24) as avg_uptime,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                    SELECT * from generate_series(
                      '${startDate}',
                      '${endDate}', INTERVAL '1 day'
                    )
                    )
                    select generate_series as label,
                    coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with res as(
                    select
                    avg(avg_uptime)*100/(2*24) as avg_uptime,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                    SELECT * from generate_series(
                      '${startDate}',
                      '${endDate}', INTERVAL '1 day'
                    )
                    )
                    select generate_series as label,
                    coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    ),
                    res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime)*100/(60*30) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
                    select venue_id from venue_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2)::INT end,0) as avg_uptime from (
                    select avg(avg_uptime)*100/(60*30) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    ),
                    res as(
                    select
                    avg(avg_uptime)*100/(2*24) as avg_uptime,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                    SELECT * from generate_series(
                    '${startDate}',
                    '${endDate}', INTERVAL '1 day'
                    )
                    )
                    select generate_series as label,
                    coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return ` 
                    with res as(
                    select
                    avg(avg_uptime)*100/(2*24) as avg_uptime,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                    SELECT * from generate_series(
                      '${startDate}',
                      '${endDate}', INTERVAL '1 day'
                    )
                    )
                    select generate_series as label,
                    coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc`
            }
        }
    }

    getRebootTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset, isShastaAdmin } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    )

                    select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (
                    select venue_id from venue_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    ),
                    res as(
                    select
                    sum(total_reboot) as total_reboot,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                         '${startDate}',
                         '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label,
                    coalesce(total_reboot,0)::INT as total_reboot
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with res as(
                    select
                    sum(total_reboot) as total_reboot,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label,
                    coalesce(total_reboot,0)::INT as total_reboot
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {

            const rebootConfig = this.getRebootConfiguration(isShastaAdmin);
        
            const venueListCTE = children ? `
                venue_list as (
                    select unnest(children) as venue_id from public."Venue" 
                    where venue_id = ${venue_id} and is_active = true
                    union select ${venue_id} as venue_id
                ),` : '';
            
            const venueFilter = children 
                ? 'venue_id in (select venue_id from venue_list)'
                : `venue_id = ${venue_id}`;
            
            const timeGrouping = diffDays === 0 
                ? {
                    groupBy: `date_bin('${frequency}', ${bucket_name}, '${startDate}')`,
                    seriesInterval: `'${frequency}'`,
                    seriesStart: `'${startDate}'::timestamp`,
                    seriesEnd: `('${endDate}'::timestamp - INTERVAL '1 hour')`
                }
                : {
                    groupBy: `date_bin('1 day', bucket_30_m, '${startDate}')`,
                    seriesInterval: `'1 day'`,
                    seriesStart: `'${startDate}'`,
                    seriesEnd: `'${endDate}'`
                };
            
            return `
                with ${venueListCTE}
                res as (
                    select timestamp as label, ${rebootConfig.subSelectQuery} 
                    from (
                        select ${rebootConfig.rebootSelection},
                            ${timeGrouping.groupBy} as timestamp 
                        from ${table_name} 
                        where ${venueFilter} 
                        and ${bucket_name} >= '${startDate}' 
                        and ${bucket_name} <= '${endDate}' 
                        group by timestamp
                    ) as graph_data
                )
                select ${rebootConfig.selectFields}, interval as label 
                FROM generate_series(${timeGrouping.seriesStart}, ${timeGrouping.seriesEnd}, INTERVAL ${timeGrouping.seriesInterval}) as interval 
                left join res on (res.label = interval) 
                order by interval`;

            // let rebootSelection = isShastaAdmin ? 
            // `
            //     coalesce(sum(total_reboots), 0) as total,
            //     coalesce(sum(factory_reboots), 0) as factory,
            //     coalesce(sum(admin_reboots), 0) as reboot,
            //     coalesce(sum(upgrade_reboots), 0) as upgrade,
            //     coalesce(sum(transfer_reboots), 0) as transfer,
            //     coalesce(sum(certupdate_reboots), 0) as certupdate,
            //     coalesce(sum(fixedconfig_reboots), 0) as fixedconfig,
            //     coalesce(sum(bdfupdated_reboots), 0) as bdfupdated,
            //     coalesce(sum(shasta_wd_reboots), 0) as shasta_wd,
            //     coalesce(sum(upgradefailed_reboots), 0) as upgradefailed,
            //     coalesce(sum(crashlog_reboots), 0) as crashlog,
            //     coalesce(sum(coldboot_reboots), 0) as coldboot
            // ` 
            // :
            // `
            //     coalesce(sum(total_reboots), 0) as total,
            //     coalesce(sum(factory_reboots + admin_reboots + upgrade_reboots + transfer_reboots + certupdate_reboots + fixedconfig_reboots), 0) as admin,
            //     coalesce(sum(shasta_wd_reboots + upgradefailed_reboots + crashlog_reboots + coldboot_reboots), 0) as unexpected
            // `
            // let subSelectQuery = isShastaAdmin ?
            // `
            //     total, factory, reboot, upgrade, transfer, certupdate, fixedconfig, bdfupdated, shasta_wd, upgradefailed, crashlog, coldboot
            // `:
            // `
            //     total, admin, unexpected
            // `

            // let selectfields = isShastaAdmin ?
            // `
            //     coalesce(res.total::int, 0) as total,
            //     coalesce(res.factory::int, 0) as factory,
            //     coalesce(res.reboot::int, 0) as reboot,
            //     coalesce(res.upgrade::int, 0) as upgrade,
            //     coalesce(res.transfer::int, 0) as transfer,
            //     coalesce(res.certupdate::int, 0) as certupdate,
            //     coalesce(res.fixedconfig::int, 0) as fixedconfig,
            //     coalesce(res.bdfupdated::int, 0) as "bdfUpdated",
            //     coalesce(res.shasta_wd::int, 0) as shasta_wd,
            //     coalesce(res.upgradefailed::int, 0) as upgradefailed,
            //     coalesce(res.crashlog::int, 0) as crashlog,
            //     coalesce(res.coldboot::int, 0) as coldboot
            // `:
            // `
            //     coalesce(res.total::int, 0) as total,
            //     coalesce(res.admin::int, 0) as admin,
            //     coalesce(res.unexpected::int, 0) as unexpected
            // `
            // if (diffDays == 0) {
            //     if (children)
            //         return `
            //         with venue_list as (
            //         select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
            //         union
            //         select ${venue_id} as venue_id
            //         ),
            //         res as (
            //         select timestamp as label, ${subSelectQuery} from (select 
            //         ${rebootSelection},
            //         date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
            //         select venue_id from venue_list
            //         ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            //         ) as graph_data)
            //         select ${selectfields}, interval as label 
            //         FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            //         left join res on (res.label = interval) order by interval
            //         `
            //     else
            //         return `
            //         with res as (
            //         select timestamp as label, ${subSelectQuery} from (select ${rebootSelection}, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            //         ) as graph_data)
            //         select ${selectfields}, interval as label 
            //         FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            //         left join res on (res.label = interval) order by interval
            //         `
            // } else {
            //     if (children)
            //         return `
            //         with venue_list as (
            //         select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
            //         union
            //         select ${venue_id} as venue_id
            //         ),
            //         res as(
            //         select
            //         ${rebootSelection},
            //         date_bin('1 day', bucket_30_m,'${startDate}') as label
            //         from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
            //         ),
            //         ideal_series as (
            //             SELECT * from generate_series(
            //             '${startDate}',
            //             '${endDate}', INTERVAL '1 day'
            //             )
            //         )
            //         select generate_series as label,
            //         ${selectfields}
            //         from ideal_series ids
            //         left join res vs
            //         on(vs.label = ids.generate_series)
            //         order by ids.generate_series asc
            //         `
            //     else
            //         return `
            //         with res as(
            //         select
            //         ${rebootSelection},
            //         date_bin('1 day', bucket_30_m,'${startDate}') as label
            //         from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
            //         ),
            //         ideal_series as (
            //             SELECT * from generate_series(
            //             '${startDate}',
            //             '${endDate}', INTERVAL '1 day'
            //             )
            //         )
            //         select generate_series as label,
            //         ${selectfields}
            //         from ideal_series ids
            //         left join res vs
            //         on(vs.label = ids.generate_series)
            //         order by ids.generate_series asc
            //         `
            // }
        }
    }

    private getRebootConfiguration(isShastaAdmin: boolean) {
        if (isShastaAdmin) {
            return {
                rebootSelection: `
                    coalesce(sum(total_reboots), 0) as total,
                    coalesce(sum(factory_reboots), 0) as factory,
                    coalesce(sum(admin_reboots), 0) as reboot,
                    coalesce(sum(upgrade_reboots), 0) as upgrade,
                    coalesce(sum(transfer_reboots), 0) as transfer,
                    coalesce(sum(certupdate_reboots), 0) as certupdate,
                    coalesce(sum(fixedconfig_reboots), 0) as fixedconfig,
                    coalesce(sum(bdfupdated_reboots), 0) as bdfupdated,
                    coalesce(sum(shasta_wd_reboots), 0) as shasta_wd,
                    coalesce(sum(upgradefailed_reboots), 0) as upgradefailed,
                    coalesce(sum(crashlog_reboots), 0) as crashlog,
                    coalesce(sum(coldboot_reboots), 0) as coldboot`,
                subSelectQuery: `total, factory, reboot, upgrade, transfer, certupdate, fixedconfig, bdfupdated, shasta_wd, upgradefailed, crashlog, coldboot`,
                selectFields: `
                    coalesce(res.total::int, 0) as total,
                    coalesce(res.factory::int, 0) as factory,
                    coalesce(res.reboot::int, 0) as reboot,
                    coalesce(res.upgrade::int, 0) as upgrade,
                    coalesce(res.transfer::int, 0) as transfer,
                    coalesce(res.certupdate::int, 0) as certupdate,
                    coalesce(res.fixedconfig::int, 0) as fixedconfig,
                    coalesce(res.bdfupdated::int, 0) as "bdfUpdated",
                    coalesce(res.shasta_wd::int, 0) as shasta_wd,
                    coalesce(res.upgradefailed::int, 0) as upgradefailed,
                    coalesce(res.crashlog::int, 0) as crashlog,
                    coalesce(res.coldboot::int, 0) as coldboot`
            };
        } else {
            return {
                rebootSelection: `
                    coalesce(sum(total_reboots), 0) as total,
                    coalesce(sum(factory_reboots + admin_reboots + upgrade_reboots + transfer_reboots + certupdate_reboots + fixedconfig_reboots), 0) as admin,
                    coalesce(sum(shasta_wd_reboots + upgradefailed_reboots + crashlog_reboots + coldboot_reboots), 0) as unexpected`,
                subSelectQuery: `total, admin, unexpected`,
                selectFields: `
                    coalesce(res.total::int, 0) as total,
                    coalesce(res.admin::int, 0) as admin,
                    coalesce(res.unexpected::int, 0) as unexpected`
            };
        }
    }

    getUplinkTrafficTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    )
            
                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (
                            select venue_id from venue_list
                        ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ), 
                    res as(
                        select 
                            coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                            coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                            time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                            from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                        ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                            )
                        )
                    select generate_series as label, 
                    coalesce(rx_bytes, 0) as rx_bytes,
                    coalesce(tx_bytes, 0) as tx_bytes
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with res as(
                        select 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, 
                    coalesce(rx_bytes, 0) as rx_bytes,
                    coalesce(tx_bytes, 0) as tx_bytes
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30 * 60
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ),
                    res as (
                        select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                            select
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
                            select venue_id from venue_list
                        ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data)
                    select interval as label,
                    coalesce(total_tx_data,0) as total_tx_data, 
                    coalesce(total_rx_data,0) as total_rx_data,
                    coalesce(min_tx_rate, 0) as min_tx_rate,
                    coalesce(max_tx_rate, 0) as max_tx_rate,
                    coalesce(min_rx_rate, 0) as min_rx_rate,
                    coalesce(max_rx_rate, 0) as max_rx_rate,
                    coalesce(avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(avg_rx_rate, 0) as avg_rx_rate 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                        select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                            select
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id = '${venue_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data)
                    select interval as label,
                    coalesce(total_tx_data,0) as total_tx_data, 
                    coalesce(total_rx_data,0) as total_rx_data,
                    coalesce(min_tx_rate, 0) as min_tx_rate,
                    coalesce(max_tx_rate, 0) as max_tx_rate,
                    coalesce(min_rx_rate, 0) as min_rx_rate,
                    coalesce(max_rx_rate, 0) as max_rx_rate,
                    coalesce(avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(avg_rx_rate, 0) as avg_rx_rate 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                var intervalInSeconds = 24 * 60 * 60
                if (children)
                    return `
                    with venue_list as (
                      select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                      union
                      select ${venue_id} as venue_id
                    ), 
                    res as(
                        select 
                        coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        date_bin('1 day', bucket_30_m,'${startDate}') as label 
                        from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                    ),
                    ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                    )
                    select generate_series as label,
                    coalesce(total_tx_data,0) as total_tx_data, 
                    coalesce(total_rx_data,0) as total_rx_data,
                    coalesce(min_tx_rate, 0) as min_tx_rate,
                    coalesce(max_tx_rate, 0) as max_tx_rate,
                    coalesce(min_rx_rate, 0) as min_rx_rate,
                    coalesce(max_rx_rate, 0) as max_rx_rate,
                    coalesce(avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(avg_rx_rate, 0) as avg_rx_rate 
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                `
                else
                    return `
                    with res as(
                        select 
                        coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        date_bin('1 day', bucket_30_m,'${startDate}') as label 
                        from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                    ),
                     ideal_series as (
                         SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                          )
                     )
                    select generate_series as label,
                    coalesce(total_tx_data,0) as total_tx_data, 
                    coalesce(total_rx_data,0) as total_rx_data,
                    coalesce(min_tx_rate, 0) as min_tx_rate,
                    coalesce(max_tx_rate, 0) as max_tx_rate,
                    coalesce(min_rx_rate, 0) as min_rx_rate,
                    coalesce(max_rx_rate, 0) as max_rx_rate,
                    coalesce(avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(avg_rx_rate, 0) as avg_rx_rate 
                     from ideal_series ids
                                  left join res vs
                                  on(vs.label = ids.generate_series)
                                    order by ids.generate_series asc
                    `
            }
        }
    }

    getDownlinkTrafficTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                          union
                          select ${venue_id} as venue_id
                    )
            
                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (
                            select venue_id from venue_list
                        ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
                    ) as graph_data
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ), 
                    res as(
                        select 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, 
                    coalesce(rx_bytes, 0) as rx_bytes,
                    coalesce(tx_bytes, 0) as tx_bytes
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with res as(
                        select 
                            coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                            coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                            time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                            from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, 
                    coalesce(rx_bytes, 0) as rx_bytes,
                    coalesce(tx_bytes, 0) as tx_bytes
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30 * 60
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ),
                    res as (
                        select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                            select
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
                                select venue_id from venue_list
                                ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp) as graph_data
                        )
                        select interval as label,
                        coalesce(total_tx_data,0) as total_tx_data, 
                        coalesce(total_rx_data,0) as total_rx_data,
                        coalesce(min_tx_rate, 0) as min_tx_rate,
                        coalesce(max_tx_rate, 0) as max_tx_rate,
                        coalesce(min_rx_rate, 0) as min_rx_rate,
                        coalesce(max_rx_rate, 0) as max_rx_rate,
                        coalesce(avg_tx_rate, 0) as avg_tx_rate,
                        coalesce(avg_rx_rate, 0) as avg_rx_rate 
                        FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                        left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                        select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                            select
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id = '${venue_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
                    
                        ) as graph_data
                    )
                    select interval as label,
                    coalesce(total_tx_data,0) as total_tx_data, 
                    coalesce(total_rx_data,0) as total_rx_data,
                    coalesce(min_tx_rate, 0) as min_tx_rate,
                    coalesce(max_tx_rate, 0) as max_tx_rate,
                    coalesce(min_rx_rate, 0) as min_rx_rate,
                    coalesce(max_rx_rate, 0) as max_rx_rate,
                    coalesce(avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(avg_rx_rate, 0) as avg_rx_rate 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                var intervalInSeconds = 24*60*60
                if (children)
                    return `
                        with venue_list as (
                          select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                          union
                          select ${venue_id} as venue_id
                        ), res as(
                            select 
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                            date_bin('1 day', bucket_30_m,'${startDate}') as label 
                            from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
                        ),
                         ideal_series as (
                             SELECT * from generate_series(
                                '${startDate}',
                                '${endDate}', INTERVAL '1 day'
                              )
                         )
                         select generate_series as label,
                         coalesce(total_tx_data,0) as total_tx_data, 
                         coalesce(total_rx_data,0) as total_rx_data,
                         coalesce(min_tx_rate, 0) as min_tx_rate,
                         coalesce(max_tx_rate, 0) as max_tx_rate,
                         coalesce(min_rx_rate, 0) as min_rx_rate,
                         coalesce(max_rx_rate, 0) as max_rx_rate,
                         coalesce(avg_tx_rate, 0) as avg_tx_rate,
                         coalesce(avg_rx_rate, 0) as avg_rx_rate 
                        from ideal_series ids
                            left join res vs
                            on(vs.label = ids.generate_series)
                            order by ids.generate_series asc
                        
                        `
                else
                    return `
                        with res as(
                            select 
                            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                            date_bin('1 day', bucket_30_m,'${startDate}') as label 
                            from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
                        ),
                         ideal_series as (
                             SELECT * from generate_series(
                                '${startDate}',
                                '${endDate}', INTERVAL '1 day'
                              )
                         )
                         select generate_series as label,
                         coalesce(total_tx_data,0) as total_tx_data, 
                         coalesce(total_rx_data,0) as total_rx_data,
                         coalesce(min_tx_rate, 0) as min_tx_rate,
                         coalesce(max_tx_rate, 0) as max_tx_rate,
                         coalesce(min_rx_rate, 0) as min_rx_rate,
                         coalesce(max_rx_rate, 0) as max_rx_rate,
                         coalesce(avg_tx_rate, 0) as avg_tx_rate,
                         coalesce(avg_rx_rate, 0) as avg_rx_rate 
                         from ideal_series ids
                            left join res vs
                            on(vs.label = ids.generate_series)
                            order by ids.generate_series asc
                        `
            }
        }
    }

    getUserdeviceTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                        with venue_list as (
                          select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                          union
                          select ${venue_id} as venue_id
                        )

                        select timestamp as label, device_count::integer from (
                            select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (
                                select venue_id from venue_list
                            )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                        ) as graph_data;

                        `
                else
                    return `
                    select timestamp as label, device_count::integer from (
                        select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            } else {
                if (children)
                    return `
                            with venue_list as (
                              select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                              union
                              select ${venue_id} as venue_id
                            ), res as(select  bucket_30_m,
                                unnest(mac_list) as mac
                                from ${table_name}  where venue_id in(select venue_id from venue_list) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                               ),
                               vals as(
                              select time_bucket('1 day',bucket_30_m, '${timezone_Offset} minutes'::INTERVAL) as label,
                                    count(distinct mac)::integer as device_count from res
                                            group by label
                               ),
                               ideal_series as (
                                   SELECT * from generate_series(
                                      '${startDate}',
                                      '${endDate}', INTERVAL '1 day'
                                    )
                               )
                               select generate_series as label, coalesce(device_count, 0) as device_count from ideal_series ids
                                left join vals vs
                                on(vs.label = ids.generate_series)
                                  order by ids.generate_series asc
                            `
                else
                    return `
                    with res as(select  bucket_30_m,
                        unnest(mac_list) as mac
                        from ${table_name}  where venue_id = ${venue_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                       ),
                       vals as(
                      select time_bucket('1 day',bucket_30_m, '${timezone_Offset} minutes'::INTERVAL) as label,
                            count(distinct mac)::integer as device_count from res
                                    group by label
                       ),
                       ideal_series as (
                           SELECT * from generate_series(
                              '${startDate}',
                              '${endDate}', INTERVAL '1 day'
                            )
                       )
                       select generate_series as label, coalesce(device_count, 0) as device_count from ideal_series ids
                        left join vals vs
                        on(vs.label = ids.generate_series)
                          order by ids.generate_series asc
                    
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                        with venue_list as (
                          select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                          union
                          select ${venue_id} as venue_id
                        ),
                        res as (select timestamp as label, device_count::integer from (
                            select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
                                select venue_id from venue_list
                            )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                        ) as graph_data)
                        select coalesce(res.device_count,0) as device_count, interval as label 
                        FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                        left join res on (res.label = interval) order by interval
                        `
                else
                    return `
                    with res as (select timestamp as label, device_count::integer from (
                        select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.device_count,0) as device_count, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `

            } else {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ), 
                    res as(select  bucket_30_m,
                    unnest(mac_list) as mac
                    from ${table_name}  where venue_id in(select venue_id from venue_list) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                    ),
                    vals as(
                    select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                        count(distinct mac)::integer as device_count from res
                                group by label
                    ),
                    ideal_series as (
                       SELECT * from generate_series(
                          '${startDate}',
                          '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(device_count, 0) as device_count from ideal_series ids
                    left join vals vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                        with res as(select  bucket_30_m,
                            unnest(mac_list) as mac
                            from ${table_name}  where venue_id = ${venue_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                           ),
                           vals as(
                          select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                                count(distinct mac)::integer as device_count from res
                                        group by label
                           ),
                           ideal_series as (
                               SELECT * from generate_series(
                                  '${startDate}',
                                  '${endDate}', INTERVAL '1 day'
                                )
                           )
                           select generate_series as label, coalesce(device_count, 0) as device_count from ideal_series ids
                            left join vals vs
                            on(vs.label = ids.generate_series)
                              order by ids.generate_series asc
                        
                        `
            }
        }
    }

    getTrafficGraphForVenue(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, venueIds } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
            coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            time_bucket_gapfill('${frequency}', ${bucket_name}) as label from ${table_name} 
            where venue_id in (${venueIds}
            ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and 
            traffic_type is not null group by label
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            with res as 
            (select coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label from ${table_name} 
            where venue_id in (${venueIds}
            ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and 
            traffic_type is not null group by label)
            select coalesce(res.tx_bytes,0) as tx_bytes, coalesce(res.rx_bytes,0) as rx_bytes, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            left join res on (res.label = interval) order by interval
            `
        }
    }

    getClientGraphForVenue(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, venueIds } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            select timestamp as label, device_count::integer from (
            select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (${venueIds}
            )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            ) as graph_data;
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            with res as (select timestamp as label, device_count::integer from (
            select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (${venueIds}
            )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            ) as graph_data)
            select coalesce(res.device_count,0) as device_count, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            left join res on (res.label = interval) order by interval;
            `
        }
    }

    getTrafficGraphForMultipleVenues(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, venueIds, rollup } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `select 
            venue_id,
            coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
            coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            time_bucket_gapfill('${frequency}', ${bucket_name}) as label from ${table_name} 
            where venue_id in (${venueIds.join(',')}) and  
            ${bucket_name} >= '${startDate}' and 
            ${bucket_name} <= '${endDate}' and 
            traffic_type is not null 
            group by label, venue_id
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            let query = rollup == true ?
            `
            with res as (select 
            venue.venue_id,
            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            
            from "Venue" venue left join ${table_name} traffic on (
                case
					when venue_type = 1 then venue.venue_id = traffic.venue_id or traffic.venue_id = any(venue.children)
				else
					venue.venue_id = traffic.venue_id end
            ) 
            where venue.venue_id in (${venueIds.join(',')}) and  
            ${bucket_name} >= '${startDate}' and 
            ${bucket_name} <= '${endDate}' and 
            traffic_type is not null 
            group by label, venue.venue_id
            order by label, venue.venue_id),
            ideal_series as (
            select
            v.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as v
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res.tx_bytes, 0) as tx_bytes,
            coalesce(res.rx_bytes, 0) as rx_bytes
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;
            `
            :
            `with res as (select 
            venue_id,
            coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
            coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label from ${table_name} 
            where venue_id in (${venueIds.join(',')}) and  
            ${bucket_name} >= '${startDate}' and 
            ${bucket_name} <= '${endDate}' and 
            traffic_type is not null 
            group by label, venue_id
            order by label, venue_id),
            ideal_series as (
            select
            v.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as v
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res.tx_bytes, 0) as tx_bytes,
            coalesce(res.rx_bytes, 0) as rx_bytes
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;
            `
            return query
        }
    }

    getClientGraphForMultipleVenues(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, venueIds, rollup } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `select 
            venue_id, 
            time_bucket_gapfill('${frequency}',${bucket_name}) as label,
            coalesce(count(distinct mac),0 )::integer as device_count 
              from (select  
              venue_id,
              ${bucket_name},
              unnest(mac_list) as mac
              from ${table_name}  where venue_id in(${venueIds?.join(',')}) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'
            ) as graph 
            where ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'
            group by label, venue_id       
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            let query = rollup == true ?
            `
            WITH venue_rollup AS (
                SELECT
                    v.venue_id AS root_venue_id,
                    v.venue_id AS src_venue_id
                FROM "Venue" v

                UNION ALL

                SELECT
                    v.venue_id AS root_venue_id,
                    c.child_id AS src_venue_id
                FROM "Venue" v
                CROSS JOIN LATERAL unnest(v.children) AS c(child_id)
                WHERE v.venue_type = 1
            ),

            raw_macs AS (
                SELECT
                    r.root_venue_id AS venue_id,
                    date_bin('${frequency}', ${bucket_name}, '${startDate}'::timestamp) AS label,
                    unnest(c.mac_list) AS mac
                FROM ${table_name} c
                JOIN venue_rollup r
                    ON r.src_venue_id = c.venue_id
                WHERE r.root_venue_id IN (${venueIds?.join(',')})
                AND c.bucket_30_m >= '${startDate}'
                AND c.bucket_30_m <= '${endDate}'
            ),

            deduped AS (
                SELECT DISTINCT
                    venue_id,
                    label,
                    mac
                FROM raw_macs
            ),

            agg_counts AS (
                SELECT
                    venue_id,
                    label,
                    count(*)::integer AS device_count
                FROM deduped
                GROUP BY
                    venue_id,
                    label
            ),

            ideal_series AS (
                SELECT
                    v.venue_id,
                    generate_series(
                        '${startDate}'::timestamp,
                        '${endDate}'::timestamp,
                        interval '${frequency}'
                    ) AS label
                FROM (SELECT DISTINCT venue_id FROM deduped) v
            )

            SELECT
                isr.label,
                isr.venue_id,
                COALESCE(ac.device_count, 0) AS device_count
            FROM ideal_series isr
            LEFT JOIN agg_counts ac
                ON isr.label = ac.label
            AND isr.venue_id = ac.venue_id
            ORDER BY
                isr.label,
                isr.venue_id;            
            `
            :
            `with res as (select 
            venue_id, 
            date_bin('${frequency}',${bucket_name}, '${startDate}') as label,
            coalesce(count(distinct mac),0 )::integer as device_count 
              from (select  
              venue_id,
              ${bucket_name},
              unnest(mac_list) as mac
              from ${table_name}  where venue_id in(${venueIds?.join(',')}) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'
             ) as graph 
            where ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'
            group by label, venue_id
            order by label, venue_id),
            ideal_series as (
            select
            v.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as v
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res.device_count, 0) as device_count
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;`

            return query
        }
    }

    getCloudConnectivityForMultipleVenues(params: any) {
        let { frequency, bucket_name, table_name, venueIds, startDate, endDate} = params;
        let query = 
        `
         with res as (
            select 
            venue.venue_id,
            sum(total_time) as "totalTime",
            sum(connected_time) as "connectedTime",
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            from "Venue" venue left join ${table_name} connection on (
                case when venue_type = 1 then venue.venue_id = connection.venue_id or connection.venue_id = any(venue.children)
				    else venue.venue_id = connection.venue_id end
            )
            where venue.venue_id in (${venueIds}) and  
                ${bucket_name} >= '${startDate}' and 
                ${bucket_name} < '${endDate}'
                group by label, venue.venue_id),
            ideal_series as (
            select
            o.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp - interval '1 day',
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as o
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res."connectedTime", 0)::double precision as "connectedTime",
            coalesce(round((res."connectedTime"::numeric/res."totalTime"::numeric)*100, 0),0)::double precision as "percentageConnected"
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;
        `
        return query
    }

    getUptimeForMultipleVenues(params:any) {
        let {venueIds} = params;
        let query = 
        `
        select venue.venue_id, coalesce(round(avg(uptime_reported::numeric),0)::double precision,0) as "uptimeReported" from 
        "Venue" venue left join "Infrastructure" infra on (
            case when venue_type = 1 then venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)
                else venue.venue_id = infra.venue_id end
        )
        where infra.is_active = true and infra.real_infra = true and infra.status = 'connected' and venue.venue_id in (${venueIds})
        group by venue.venue_id
        `
        return query
    }

    getTemperatureTrendForVenue(params: any) {
        let { diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                          union
                          select ${venue_id} as venue_id
                    )
            
                    select timestamp as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature from (
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (select venue_id from venue_list) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature from (
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature, 
                    time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ), 
                    res as(
                        select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                        round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                        round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where venue_id in (select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    res as(
                        select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                        round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                        round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where venue_id = '${venue_id}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with venue_list as (
                        select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                        union
                        select ${venue_id} as venue_id
                    ),
                    res as (
                        select timestamp as label, avg_temperature, min_temperature, max_temperature from (
                            select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                            round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                            round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where venue_id in (
                            select venue_id from venue_list
                            ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data
                    )
                    select interval as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, avg_temperature, min_temperature, max_temperature from (
                        select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                        round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                        round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp 
                        from ${table_name} where venue_id = '${venue_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select interval as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `
                    with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                    ),
                    res as(
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where venue_id in(select venue_id from venue_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with res as(
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                    from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        }
    }

    getRebootTrendForMultipleVenues(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, venueIds, isShastaAdmin } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return ``
        } else if (process.env.TIMESCALE_DB == 'false') {
            let query = isShastaAdmin == true ?
            `with res as (select 
            venue.venue_id,
            coalesce(sum(total_reboots), 0) as total,
            coalesce(sum(factory_reboots), 0) as factory,
            coalesce(sum(admin_reboots), 0) as reboot,
            coalesce(sum(upgrade_reboots), 0) as upgrade,
            coalesce(sum(transfer_reboots), 0) as transfer,
            coalesce(sum(certupdate_reboots), 0) as certupdate,
            coalesce(sum(fixedconfig_reboots), 0) as fixedconfig,
            coalesce(sum(bdfupdated_reboots), 0) as bdfupdated,
            coalesce(sum(shasta_wd_reboots), 0) as shasta_wd,
            coalesce(sum(upgradefailed_reboots), 0) as upgradefailed,
            coalesce(sum(crashlog_reboots), 0) as crashlog,
            coalesce(sum(coldboot_reboots), 0) as coldboot,
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            from "Venue" venue 
            left join ${table_name} reboot on (
                case
                    when venue_type = 1 then venue.venue_id = reboot.venue_id or reboot.venue_id = any(venue.children)
                    else venue.venue_id = reboot.venue_id
                end
            )
            where venue.venue_id in (${venueIds.join(',')}) and  
            ${bucket_name} >= '${startDate}' and 
            ${bucket_name} <= '${endDate}'
            group by label, venue.venue_id
            order by label, venue.venue_id),
            ideal_series as (
            select
            v.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as v
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res.total::int, 0) as total,
            coalesce(res.factory::int, 0) as factory,
            coalesce(res.reboot::int, 0) as reboot,
            coalesce(res.upgrade::int, 0) as upgrade,
            coalesce(res.transfer::int, 0) as transfer,
            coalesce(res.certupdate::int, 0) as certupdate,
            coalesce(res.fixedconfig::int, 0) as fixedconfig,
            coalesce(res.bdfupdated::int, 0) as "bdfUpdated",
            coalesce(res.shasta_wd::int, 0) as shasta_wd,
            coalesce(res.upgradefailed::int, 0) as upgradefailed,
            coalesce(res.crashlog::int, 0) as crashlog,
            coalesce(res.coldboot::int, 0) as coldboot
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;
            `
            :
            `with res as (select 
            venue.venue_id,
            coalesce(sum(total_reboots), 0) as total,
            coalesce(sum(factory_reboots + admin_reboots + upgrade_reboots + transfer_reboots + certupdate_reboots + fixedconfig_reboots), 0) as admin,
            coalesce(sum(shasta_wd_reboots + upgradefailed_reboots + crashlog_reboots + coldboot_reboots), 0) as unexpected,
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            from "Venue" venue 
            left join ${table_name} reboot on (
                case
                    when venue_type = 1 then venue.venue_id = reboot.venue_id or reboot.venue_id = any(venue.children)
                    else venue.venue_id = reboot.venue_id
                end
            )
            where venue.venue_id in (${venueIds.join(',')}) and  
            ${bucket_name} >= '${startDate}' and 
            ${bucket_name} <= '${endDate}'
            group by label, venue.venue_id
            order by label, venue.venue_id),
            ideal_series as (
            select
            v.venue_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct venue_id from res) as v
            )
            select 
            ideal_series.interval as label,
            ideal_series.venue_id,
            coalesce(res.total::int, 0) as total,
            coalesce(res.admin::int, 0) as admin,
            coalesce(res.unexpected::int, 0) as unexpected
            from ideal_series
            left join res on res.label = ideal_series.interval and res.venue_id = ideal_series.venue_id
            order by label, venue_id;
            `
            return query
        }
    }

    getPeakTemperature(params: any) {
        let { venueIds } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return ``
        } else if (process.env.TIMESCALE_DB == 'false') {
            let query = `
            with infra as (
                select i.infra_item_id as infra_id, i.venue_id, i.org_id, it.min_threshold, it.throttling_threshold, it.danger_threshold 
                from "Infrastructure" i left join "InfraType" it on i.infra_type_id = it.infra_type_id
                where i.is_active = true and i.venue_id in (${venueIds.join(',')})
            ),

            temp as (
                select i.*, 
                isr.temperature,
                case when isr.temperature >= i.danger_threshold then 3
                when isr.temperature >= i.throttling_threshold then 2
                else 1 end as severity
                from infra i left join infra_stats_realtime isr on i.infra_id = isr.infra_id and i.venue_id = isr.venue_id and i.org_id = isr.org_id
            ),

            max_severity_per_venue as (
                select 
                    venue_id,
                    max(severity) as highest_severity
                from temp
                group by venue_id
            ),

            peak_temp_per_venue as (
                select 
                    t.venue_id,
                    mspv.highest_severity as peak_severity,
                    max(t.temperature) as peak_temperature
                from temp t
                join max_severity_per_venue mspv 
                    on t.venue_id = mspv.venue_id and t.severity = mspv.highest_severity
                group by t.venue_id, mspv.highest_severity
            ),

            ranked_min_temp as (
                select
                    venue_id,
                    temperature as min_temperature,
                    severity as min_severity,
                    row_number() over (partition by venue_id order by temperature asc) as rn
                from temp
            ),

            avg_temp_per_venue as (
                select 
                    venue_id,
                    avg(temperature) as avg_temperature
                from temp
                group by venue_id
            ),

            avg_temp_thresholds as (
                select 
                    a.venue_id,
                    a.avg_temperature,
                    max(case when a.avg_temperature >= i.danger_threshold then 3
                            when a.avg_temperature >= i.throttling_threshold then 2
                            else 1 end) as avg_severity
                from avg_temp_per_venue a
                join infra i on a.venue_id = i.venue_id
                group by a.venue_id, a.avg_temperature
            )

            select 
                p.venue_id,
                coalesce(p.peak_temperature, 0) as peak_temperature,
                p.peak_severity,
                coalesce(r.min_temperature, 0) as min_temperature,
                r.min_severity,
                coalesce(round(a.avg_temperature), 0) as avg_temperature,
                a.avg_severity
            from peak_temp_per_venue p
            join ranked_min_temp r on p.venue_id = r.venue_id and r.rn = 1
            join avg_temp_thresholds a on p.venue_id = a.venue_id
            order by p.venue_id;
            `
            return query
        }
    }

    getLoadTrendForVstackVenue(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id } = params;
        if (diffDays == 0)
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                load as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_load as (
                    select l.* from load l
                    join "Infrastructure" i 
                    on l.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                res as (
                    select 
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as label,
                        case when avg(avg_load) >= 100 then 100 else round(avg(avg_load)::numeric, 2)::double precision end as load,
                        case when max(max_load) >= 100 then 100 else round(max(max_load)::numeric, 2)::double precision end as max_load,
                        case when min(min_load) >= 100 then 100 else round(min(min_load)::numeric, 2)::double precision end as min_load
                    from filtered_load
                    group by label
                )
                select 
                    coalesce(res.load, 0) as load,
                    coalesce(res.min_load, 0) as min_load,
                    coalesce(res.max_load, 0) as max_load,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '${frequency}') as interval
                left join res on res.label = interval order by interval
            `
        else
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                load as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and bucket_30_m >= '${startDate}'
                    and bucket_30_m <= '${endDate}'
                ),
                filtered_load as (
                    select l.*
                    from load l
                    join "Infrastructure" i 
                        on l.device_serial = i.mac_address
                    where
                        i.infra_category = 2
                        and i.is_active = true
                ),
                res as (
                    select
                        date_bin('1 day', bucket_30_m, '${startDate}') as label,
                        case when avg(avg_load) >= 100 then 100 else round(avg(avg_load)::numeric, 2)::double precision end as load,
                        case when min(min_load) >= 100 then 100 else round(min(min_load)::numeric, 2)::double precision end as min_load,
                        case when max(max_load) >= 100 then 100 else round(max(max_load)::numeric, 2)::double precision end as max_load
                    from filtered_load
                    group by label
                )
                select
                    coalesce(res.load, 0) as load,
                    coalesce(res.min_load, 0) as min_load,
                    coalesce(res.max_load, 0) as max_load,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '1 day') as interval
                left join res on res.label = interval order by interval;
            `
    }

    getMemoryTrendForVstackVenue(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id } = params;
        if (diffDays == 0)
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                memory as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_memory as (
                    select m.* from memory m
                    join "Infrastructure" i 
                    on m.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                res as (
                    select 
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as label,
                        round(avg(avg_used_memory)::numeric, 2)::double precision as used_memory
                    from filtered_memory
                    group by label
                )
                select 
                    coalesce(res.used_memory, 0) as used_memory,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '${frequency}') as interval
                left join res on res.label = interval order by interval;
            `
        else
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                memory as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and bucket_30_m >= '${startDate}'
                    and bucket_30_m <= '${endDate}'
                ),
                filtered_memory as (
                    select m.* from memory m
                    join "Infrastructure" i 
                    on m.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                res as (
                    select
                        date_bin('1 day', bucket_30_m, '${startDate}') as label,
                        round(avg(avg_used_memory)::numeric, 2)::double precision as used_memory
                    from filtered_memory
                    group by label
                )
                select
                    coalesce(case when used_memory >= 100 then 100 else round(used_memory::numeric,2)::DOUBLE PRECISION end,0) as used_memory,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '1 day') as interval
                left join res on res.label = interval order by interval;
            `
    }

    getTemperatureTrendForVstackVenue(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id } = params;
        if (diffDays == 0)
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                temperature as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_temperature as (
                    select t.* from temperature t
                    join "Infrastructure" i 
                    on t.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                res as (
                    select timestamp as label, avg_temperature, min_temperature, max_temperature from (
                        select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                        round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                        round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp 
                        from filtered_temperature group by timestamp
                    ) as graph_data
                )
                select interval as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
            `
        else
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                temperature as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_temperature as (
                    select t.* from temperature t
                    join "Infrastructure" i 
                    on t.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                res as(
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from filtered_temperature group by label
                ),
                ideal_series as (
                    SELECT * from generate_series(
                    '${startDate}',
                    '${endDate}', INTERVAL '1 day'
                    )
                )
                select generate_series as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature
                from ideal_series ids
                left join res vs
                on(vs.label = ids.generate_series)
                order by ids.generate_series asc
            `
    }

    getUserdeviceTrendForVstackVenue(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id } = params;
        if (diffDays == 0)
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                userdevice as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_userdevice as (
                    select u.* from userdevice u
                    join "Infrastructure" i 
                    on u.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                distinct_userdevice as (
                    select bucket_30_m, unnest(mac_list) as mac from filtered_userdevice
                ),
                res as (
                    select 
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as label,
                        count(distinct mac)::integer as device_count
                    from distinct_userdevice
                    group by label
                )
                select 
                    coalesce(device_count, 0) as device_count,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '${frequency}') as interval
                left join res on res.label = interval order by interval;
            `
        else
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                userdevice as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                ),
                filtered_userdevice as (
                    select u.* from userdevice u
                    join "Infrastructure" i 
                    on u.device_serial = i.mac_address
                    where
                    i.infra_category = 2
                    and i.is_active = true
                ),
                distinct_userdevice as (
                    select bucket_30_m, unnest(mac_list) as mac from filtered_userdevice
                ),
                res as (
                    select
                        date_bin('1 day', bucket_30_m, '${startDate}') as label,
                        count(distinct mac)::integer as device_count
                    from distinct_userdevice
                    group by label
                )
                select
                    coalesce(device_count, 0) as device_count,
                    interval as label
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '1 day') as interval
                left join res on res.label = interval order by interval;
            `
    }

    getTrafficTrendForVstackVenue(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id, trafficType } = params;
        let intervalInSeconds = diffDays == 0 ? 30 * 60 : 24 * 60 * 60;
        
        if (diffDays == 0)
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                traffic as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and ${bucket_name} >= '${startDate}'
                    and ${bucket_name} <= '${endDate}'
                    and traffic_type = '${trafficType}'
                ),
                res as (
                    select 
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as label,
                        coalesce(round(sum(total_tx_bytes::numeric), 2)::double precision, 0) as total_tx_data,
                        coalesce(round(sum(total_rx_bytes::numeric), 2)::double precision, 0) as total_rx_data,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate
                    from traffic
                    group by label
                )
                select 
                    interval as label,
                    coalesce(res.total_tx_data, 0) as total_tx_data,
                    coalesce(res.total_rx_data, 0) as total_rx_data,
                    coalesce(res.avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(res.min_tx_rate, 0) as min_tx_rate,
                    coalesce(res.max_tx_rate, 0) as max_tx_rate,
                    coalesce(res.avg_rx_rate, 0) as avg_rx_rate,
                    coalesce(res.min_rx_rate, 0) as min_rx_rate,
                    coalesce(res.max_rx_rate, 0) as max_rx_rate
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '${frequency}') as interval
                left join res on res.label = interval order by interval
            `
        else
            return `
                with venue_list as (
                    select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    union
                    select ${venue_id} as venue_id
                ),
                traffic as (
                    select *
                    from ${table_name} 
                    where venue_id in (select venue_id from venue_list)
                    and bucket_30_m >= '${startDate}'
                    and bucket_30_m <= '${endDate}'
                    and traffic_type = '${trafficType}'
                ),
                res as (
                    select
                        date_bin('1 day', bucket_30_m, '${startDate}') as label,
                        coalesce(round(sum(total_tx_bytes::numeric), 2)::double precision, 0) as total_tx_data,
                        coalesce(round(sum(total_rx_bytes::numeric), 2)::double precision, 0) as total_rx_data,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate
                    from traffic
                    group by label
                )
                select
                    interval as label,
                    coalesce(res.total_tx_data, 0) as total_tx_data,
                    coalesce(res.total_rx_data, 0) as total_rx_data,
                    coalesce(res.avg_tx_rate, 0) as avg_tx_rate,
                    coalesce(res.min_tx_rate, 0) as min_tx_rate,
                    coalesce(res.max_tx_rate, 0) as max_tx_rate,
                    coalesce(res.avg_rx_rate, 0) as avg_rx_rate,
                    coalesce(res.min_rx_rate, 0) as min_rx_rate,
                    coalesce(res.max_rx_rate, 0) as max_rx_rate
                from generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, interval '1 day') as interval
                left join res on res.label = interval order by interval;
            `
    }

}
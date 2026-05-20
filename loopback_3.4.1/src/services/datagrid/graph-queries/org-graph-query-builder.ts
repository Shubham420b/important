import { injectable, BindingScope, inject } from "@loopback/core";
import { BaseSelector } from "../utility";

@injectable({ scope: BindingScope.SINGLETON })
export class OrgGraphQueryBuilder  {


    getMqttTrendForOrg(params: any) {
        let { diffDays, frequency, returnFieldList, orgArray, startDate, endDate, timezoneOffset, countFieldList, resReturnList } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select time_bucket_gapfill('${frequency}',timestamp) as label,
                ${returnFieldList.join(', ')}  
                from mqtt_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label order by label         
                `
            else
                return `
                with mqtt as (
                select time_bucket('${frequency}',timestamp, '${parseInt(timezoneOffset) || 0} minutes'::INTERVAL) as label,${countFieldList.join(', ')}  
                from mqtt_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label
                )            
                select ${returnFieldList.join(', ')}, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}'
                ) as interval left join mqtt on (
                mqtt.label = interval
                ) order by interval
                `
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (
                select date_bin('${frequency}',timestamp, '${startDate}') as label,
                ${returnFieldList.join(', ')}  
                from mqtt_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label order by label)
                select 
                ${resReturnList.join(', ')}   
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval`
            else
                return `
                with mqtt as (
                select date_bin('${frequency}',timestamp, '${startDate}') as label,${countFieldList.join(', ')}  
                from mqtt_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label
                )            
                select ${returnFieldList.join(', ')}, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}'
                ) as interval left join mqtt on (
                mqtt.label = interval
                ) order by interval
                `
        }
    }

    getWebhookTrendForOrg(params: any) {
        let { diffDays, frequency, returnFieldList, orgArray, startDate, endDate, timezoneOffset, countFieldList } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select  time_bucket_gapfill('${frequency}',timestamp) as label,
                ${returnFieldList.join(', ')}  
                from webhooks_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label order by label
                `
            else
                return `with webhooks as (
                select time_bucket('${frequency}',timestamp, '${parseInt(timezoneOffset) || 0} minutes'::INTERVAL) as label,${countFieldList.join(', ')}  
                    from webhooks_count_30_m_org 
                    where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                    group by label
                )            
                select ${returnFieldList.join(', ')}, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}'
                ) as interval left join webhooks on (
                webhooks.label = interval
                ) order by interval
                `
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with webhooks as (
                select  date_bin('${frequency}',timestamp, '${startDate}') as label,
                ${countFieldList.join(', ')}  
                from webhooks_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label order by label
                )
                select ${returnFieldList.join(',')}, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}'
                ) as interval left join webhooks on (
                webhooks.label = interval
                ) 
                group by interval.interval
                order by interval
                `
            else
                return `with webhooks as (
                select date_bin('${frequency}',timestamp, '${startDate}') as label,${countFieldList.join(', ')}  
                from webhooks_count_30_m_org 
                where org_id in (${orgArray.join(',')}) and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by label
                )            
                select ${returnFieldList.join(', ')}, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}'
                ) as interval left join webhooks on (
                webhooks.label = interval
                ) order by interval
                `
        }
    }

    getUptimeTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return ` with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    )
      
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime*100/(60*30)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                     select avg(avg_uptime*100/(60*30)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                   `
            } else {
                if (children)
                    return ` with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),

                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime*100/(60*60*24)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                      select avg(avg_uptime*100/(60*60*24)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            }
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return ` with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime*100/(60*30)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime*100/(60*30)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                    select avg(avg_uptime*100/(60*60*24)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (
                      select avg(avg_uptime*100/(60*60*24)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                      FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                      left join res on (res.label = interval) order by interval
                    `
            }
        }

    }

    getRebootTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    )
        
                    select timestamp as label, total_reboot from (
                    select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, total_reboot from (
                      select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            } else {
                if (children)
                    return `with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    )
        
                    select timestamp as label, total_reboot from (
                    select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, total_reboot from (
                      select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            }
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    res as (
                    select timestamp as label, total_reboot from (
                    select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, total_reboot from (
                    select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    res as (
                    select timestamp as label, total_reboot from (
                    select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                    select org_id from org_list
                    ) and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, total_reboot from (
                      select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            }
        }
    }

    getInfraTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    )
                    select timestamp as label, infra_count from (
                    select coalesce(sum(infra_count),0)::INT as infra_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                        select org_id from org_list
                    ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'  group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, infra_count from (
                        select coalesce(sum(infra_count),0)::INT as infra_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'  group by timestamp
                    ) as graph_data
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                        union
                          select ${org_id} as org_id
                    ),
                    device_list   as(select  bucket_30_m,
                        unnest(infra_list) as device_serial
                        from ${table_name}  where org_id in (
                                select org_id from org_list
                        ) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                    ),
                    res as(
                        select time_bucket('1 day',bucket_30_m, '${timezone_Offset} minutes'::INTERVAL) as label,
                            count(distinct device_serial)::integer as infra_count from device_list
                            group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with 
                    device_list   as(select  bucket_30_m,
                        unnest(infra_list) as device_serial
                        from ${table_name}  where org_id = ${org_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                    ),
                    res as(
                        select time_bucket('1 day',bucket_30_m, '${timezone_Offset} minutes'::INTERVAL) as label,
                            count(distinct device_serial)::integer as infra_count from device_list
                            group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    res as (select timestamp as label, infra_count from (
                     select coalesce(sum(infra_count),0)::INT as infra_count, 
                     date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                     select org_id from org_list
                     ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'  group by timestamp
                    ) as graph_data)
                    select coalesce(res.infra_count,0) as infra_count, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval;
                    `
                else
                    return `
                    with res as ( select timestamp as label, infra_count from (
                    select coalesce(sum(infra_count),0)::INT as infra_count, 
                    date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}'  group by timestamp
                    ) as graph_data)
                    select coalesce(res.infra_count,0) as infra_count, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                    select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                    union
                    select ${org_id} as org_id
                    ),
                    device_list as(select  bucket_30_m,
                        unnest(infra_list) as device_serial
                        from infra_count_30_m_org  where org_id in (
                            select org_id from org_list
                        ) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                    ),
                    res as(
                    select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                                      count(distinct device_serial)::integer as infra_count from device_list
                                              group by label
                    ),
                    ideal_series as (
                         SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                          )
                    )
                    select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
                else
                    return `
                    with 
                    device_list as(select  bucket_30_m,
                        unnest(infra_list) as device_serial
                        from infra_count_30_m_org  where org_id = ${org_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                    ),
                    res as(
                        select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                            count(distinct device_serial)::integer as infra_count from device_list
                            group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                    left join res vs
                    on(vs.label = ids.generate_series)
                    order by ids.generate_series asc
                    `
            }
        }
    }

    getUplinkTrafficTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                if (children)
                    return `
                    with org_list as (
                      select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                      union
                      select ${org_id} as org_id
                    )
                       
                    select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data,
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,

                        time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                        select org_id from org_list
                    ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
    
                        time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
                    ) as graph_data
                    `
            } else {
                var intervalInSeconds = 24*60*60
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                        union
                        select ${org_id} as org_id
                    ),
                    res as(
                        select 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data,
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,

                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where org_id in(select org_id from org_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                    ),
                    ideal_series as (
                        SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                        )
                    )
                    select generate_series as label, 
                    coalesce(total_rx_data, 0) as total_rx_data,
                    coalesce(total_tx_data, 0) as total_tx_data,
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
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data,
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,

                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
                    ),
                    ideal_series as (
                         SELECT * from generate_series(
                            '${startDate}',
                            '${endDate}', INTERVAL '1 day'
                          )
                    )
                    select generate_series as label, 
                    coalesce(total_rx_data, 0) as total_rx_data,
                    coalesce(total_tx_data, 0) as total_tx_data,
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
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                if (children)
                    return `
                    with org_list as (
                     select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                     union
                     select ${org_id} as org_id
                    ),
                    res as (select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select 
                        coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,

                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                        select org_id from org_list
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
                        select coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,

                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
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
                var intervalInSeconds = 24*60*60
                if (children)
                    return `
                    with org_list as (
                      select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                      union
                      select ${org_id} as org_id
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
                    from ${table_name} where org_id in(select org_id from org_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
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
                            from ${table_name} where org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'up%' group by label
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

    getDownlinkTrafficTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                        union
                        select ${org_id} as org_id
                    )

                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                            select org_id from org_list
                        ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, rx_bytes, tx_bytes from (
                        select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
                    ) as graph_data
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                          union
                        select ${org_id} as org_id
                    ), 
                    res as(
                        select 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where org_id in(select org_id from org_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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
                            from ${table_name} where org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                          union
                          select ${org_id} as org_id
                    ),
                    res as (select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select
                        coalesce(round(sum(total_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(total_rx_bytes::numeric),2)::double precision,0) as total_tx_data,
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                            select org_id from org_list
                        ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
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

                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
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
                var intervalInSeconds = 24*60*60
                if (children)
                    return `
                    with org_list as (
                     select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                     union
                     select ${org_id} as org_id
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
                    from ${table_name} where org_id in(select org_id from org_list) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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
                        from ${table_name} where org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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

    getNetworkTrafficTrendForOrg(params: any) {
        let { diffDays, network_id, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                return `
                    select timestamp as label, rx_bytes, tx_bytes from (
                    select coalesce(round(sum(avg_rx_bytes::numeric),4)::double precision,0) as tx_bytes, coalesce(round(sum(avg_tx_bytes::numeric),4)::double precision,0) as rx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where network_id = ${network_id} and  org_id = ${org_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data 
                    `
            } else {
                return `
                    with res as(
                        select 
                        coalesce(round(sum(avg_rx_bytes::numeric),4)::double precision,0) as tx_bytes, 
                        coalesce(round(sum(avg_tx_bytes::numeric),4)::double precision,0) as rx_bytes, 
                        time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                        from ${table_name} where network_id = ${network_id} and  org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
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
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                return `
                    with res as (
                        select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                            select 
                            coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                            coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                            coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                            coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                            coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                            coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                            coalesce(sum(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                            coalesce(sum(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,                    
                            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where network_id = ${network_id} and  org_id = ${org_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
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
                return `
                    with res as(
                        select 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,                    
                        date_bin('1 day', bucket_30_m,'${startDate}') as label 
                        from ${table_name} where network_id = ${network_id} and  org_id = ${org_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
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

    getUserdeviceTrendForOrg(params: any) {
        let { diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                          select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                          union
                          select ${org_id} as org_id
                    )
            
                    select timestamp as label, device_count::integer from (
                            select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id in (
                                select org_id from org_list
                            )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
                else
                    return `
                    select timestamp as label, device_count::integer from (
                        select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data;
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                        union
                        select ${org_id} as org_id
                    ), 
                    res as(select  bucket_30_m,
                        unnest(mac_list) as mac
                        from ${table_name}  where org_id in (
                        select org_id from org_list
                        ) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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
                        from ${table_name}  where org_id = ${org_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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
        }
        else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                if (children)
                    return `
                    with org_list as (
                     select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                     union
                     select ${org_id} as org_id
                    ),
                    res as (select timestamp as label, device_count::integer from (
                    select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id in (
                        select org_id from org_list
                    )  and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.device_count,0) as device_count, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
                else
                    return `
                    with res as (
                    select timestamp as label, device_count::integer from (
                        select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where org_id = '${org_id}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                    ) as graph_data)
                    select coalesce(res.device_count,0) as device_count, interval as label 
                    FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                    left join res on (res.label = interval) order by interval
                    `
            } else {
                if (children)
                    return `
                    with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                        union
                        select ${org_id} as org_id
                    ), 
                    res as(select  bucket_30_m,
                        unnest(mac_list) as mac
                        from ${table_name}  where org_id in (
                            select org_id from org_list
                        ) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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
                        from ${table_name}  where org_id = ${org_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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

    getTrafficTrendForMultipleOrgs(params: any) {
        let { frequency, bucket_name, table_name, orgIds, startDate, endDate, intervalInSeconds} = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
                select 
                org.org_id,
                coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                time_bucket_gapfill('${frequency}', ${bucket_name}) as label 
                from "Organization" org left join ${table_name} traffic on (
                    case 
                    when org_type_id = 2 then org.org_id = traffic.org_id or traffic.org_id = any(org.children)
                    else org.org_id = traffic.org_id end
                )
                where org.org_id in (${orgIds.join(',')}) and  
                    ${bucket_name} >= '${startDate}' and 
                    ${bucket_name} <= '${endDate}' and 
                    traffic_type is not null 
                    group by label, org.org_id
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
                with res as (select 
                org.org_id,
                coalesce(sum(total_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as rx_bytes,
                coalesce(sum(total_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as tx_bytes,
                date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
                from "Organization" org left join ${table_name} traffic on (
                    case 
                    when org_type_id = 2 then org.org_id = traffic.org_id or traffic.org_id = any(org.children)
                    else org.org_id = traffic.org_id end
                )
                where org.org_id in (${orgIds.join(',')}) and  
                    ${bucket_name} >= '${startDate}' and 
                    ${bucket_name} <= '${endDate}' and 
                    traffic_type is not null 
                    group by label, org.org_id),
                ideal_series as (
                select
                o.org_id,
                generate_series(
                '${startDate}'::timestamp,
                '${endDate}'::timestamp,
                interval '${frequency}'
                ) as interval
                from (select distinct org_id from res) as o
                )
                select 
                ideal_series.interval as label,
                ideal_series.org_id,
                coalesce(res.tx_bytes, 0) as tx_bytes,
                coalesce(res.rx_bytes, 0) as rx_bytes
                from ideal_series
                left join res on res.label = ideal_series.interval and res.org_id = ideal_series.org_id
                order by label, org_id;
            `
        }
    }

    getClientTrendForMultipleOrgs(params: any) {
        let { frequency, bucket_name, table_name, orgIds, startDate, endDate } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            select 
                org.org_id, 
                time_bucket_gapfill('${frequency}', ${bucket_name}) as label,
                coalesce(count(distinct mac),0 )::integer as device_count 
            from
                "Organization" org left join
                (select  
                    org.org_id,
                    ${bucket_name},
                    unnest(mac_list) as mac
                        from "Organization" org left join ${table_name} clients on 
                        (
                            case 
                            when org_type_id = 2 then org.org_id = clients.org_id or clients.org_id = any(org.children)
                            else org.org_id = clients.org_id end
                        )
                    where org.org_id in (${orgIds.join(',')}) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                ) as clients on (
                        case 
                        when org_type_id = 2 then org.org_id = clients.org_id or clients.org_id = any(org.children)
                        else org.org_id = clients.org_id end
                    )
            where org.org_id in (${orgIds.join(',')}) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            group by label, org.org_id
         
        `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            WITH org_rollup AS (
                SELECT
                    o.org_id AS root_org_id,
                    o.org_id AS src_org_id
                FROM "Organization" o

                UNION ALL

                SELECT
                    o.org_id AS root_org_id,
                    c.child_id AS src_org_id
                FROM "Organization" o
                CROSS JOIN LATERAL unnest(o.children) AS c(child_id)
                WHERE o.org_type_id = 2
            ),

            raw_macs AS (
                SELECT
                    r.root_org_id AS org_id,
                    date_bin('${frequency}', c.bucket_30_m, '${startDate}'::timestamp) AS label,
                    unnest(c.mac_list) AS mac
                FROM userdevice_count_30_m_org c
                JOIN org_rollup r
                    ON r.src_org_id = c.org_id
                WHERE r.root_org_id IN (${orgIds.join(',')})
                AND c.bucket_30_m >= '${startDate}'
                AND c.bucket_30_m <= '${endDate}'
            ),

            deduped AS (
                SELECT DISTINCT
                    org_id,
                    label,
                    mac
                FROM raw_macs
            ),

            counted AS (
                SELECT
                    org_id,
                    label,
                    count(*)::integer AS device_count
                FROM deduped
                GROUP BY
                    org_id,
                    label
            ),

            ideal_series AS (
                SELECT
                    o.org_id,
                    generate_series(
                        '${startDate}'::timestamp,
                        '${endDate}'::timestamp,
                        interval '${frequency}'
                    ) AS label
                FROM (SELECT DISTINCT org_id FROM counted) o
            )

            SELECT
                s.label,
                s.org_id,
                COALESCE(c.device_count, 0) AS device_count
            FROM ideal_series s
            LEFT JOIN counted c
                ON c.org_id = s.org_id
            AND c.label  = s.label
            ORDER BY
                s.label,
                s.org_id;
        `
        }
    }

    getCloudConnectivityForMultipleOrgs(params: any) {
        let { frequency, bucket_name, table_name, orgIds, startDate, endDate} = params;
        let query = 
        `
        with res as (
            select 
            org.org_id,
            sum(total_time) as "totalTime",
            sum(connected_time) as "connectedTime",
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            from "Organization" org left join ${table_name} connection on (
                case 
                when org_type_id = 2 then org.org_id = connection.org_id or connection.org_id = any(org.children)
                else org.org_id = connection.org_id end
            )
            where org.org_id in (${orgIds}) and  
                ${bucket_name} >= '${startDate}' and 
                ${bucket_name} < '${endDate}' 
                group by label, org.org_id),
            ideal_series as (
            select
            o.org_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp - interval '1 day',
            interval '1 day'
            ) as interval
            from (select distinct org_id from res) as o
            )
            select 
            ideal_series.interval as label,
            ideal_series.org_id,
            coalesce(res."connectedTime", 0)::double precision as "connectedTime",
            coalesce(round((res."connectedTime"::numeric/res."totalTime"::numeric)*100, 0),0)::double precision as "percentageConnected"
            from ideal_series
            left join res on res.label = ideal_series.interval and res.org_id = ideal_series.org_id
            order by label asc, org_id;
        `
        return query
    }

    getUptimeForMultipleOrgs(params:any) {
        let {orgIds} = params;
        let query = 
        `
        select org.org_id, coalesce(round(avg(uptime_reported::numeric),0)::double precision,0) as "uptimeReported" from 
        "Organization" org left join "Infrastructure" infra on (
            case 
            when org_type_id = 2 then org.org_id = infra.org_id or infra.org_id = any(org.children)
            else org.org_id = infra.org_id end
        )
        where infra.is_active = true and infra.real_infra = true and infra.status = 'connected' and org.org_id in (${orgIds})
        group by org.org_id
        `
        return query
    }

    getAaaCountersTrendForOrg(params: any) {
        let { diffDays, frequency, bucketName, startDate, endDate, orgId, timezoneOffset, ssid, networkId, aaaServer, venueFilterQuery } = params;
        const sanitize = (val: string) => val.replace(/'/g, "''");
        ssid = sanitize(ssid);
        const filterClause = aaaServer ? `and aaa_server = '${sanitize(aaaServer)}'` : '';
        if (diffDays == 0)
            return `
            with res as (
            select timestamp as label, coalesce(aaa_response_accept, 0) as aaa_response_accept, coalesce(aaa_response_reject, 0) as aaa_response_reject, coalesce(aaa_response_no_res, 0) as aaa_response_no_res
            from (
                select sum(aaa_response_accept) as aaa_response_accept,
                sum(aaa_response_reject) as aaa_response_reject,
                sum(aaa_response_no_res) as aaa_response_no_res,
                date_bin('${frequency}', ${bucketName}, '${startDate}') as timestamp from aaa_avg_30_m where network_id = ${networkId} and org_id = ${orgId} and ssid = '${ssid}' ${filterClause} ${venueFilterQuery} and ${bucketName} >= '${startDate}' and ${bucketName} <= '${endDate}' group by timestamp
            ) as graph_data)
            select coalesce(res.aaa_response_accept, 0)::integer as aaa_response_accept,
            coalesce(res.aaa_response_reject, 0)::integer as aaa_response_reject,
            coalesce(res.aaa_response_no_res, 0)::integer as aaa_response_no_res,
            interval as label
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval
            left join res on (res.label = interval) order by interval
            `
        else
            return `
            with res as(
                select
                sum(aaa_response_accept) as aaa_response_accept,
                sum(aaa_response_reject) as aaa_response_reject,
                sum(aaa_response_no_res) as aaa_response_no_res,
                date_bin('1 day', bucket_30_m,'${startDate}') as label
                from aaa_avg_30_m where network_id = ${networkId} and org_id = ${orgId} and ssid = '${ssid}' ${filterClause} ${venueFilterQuery} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
            ),
             ideal_series as (
                 SELECT * from generate_series(
                    '${startDate}',
                    '${endDate}', INTERVAL '1 day'
                  )
             )
             select generate_series as label,
             coalesce(aaa_response_accept, 0)::integer as aaa_response_accept,
             coalesce(aaa_response_reject, 0)::integer as aaa_response_reject,
             coalesce(aaa_response_no_res, 0)::integer as aaa_response_no_res
             from ideal_series ids
                          left join res vs
                          on(vs.label = ids.generate_series)
                            order by ids.generate_series asc
            `
    }

    getAaaRttTrendForOrg(params: any) {
        let { diffDays, frequency, bucketName, startDate, endDate, orgId, timezoneOffset, ssid, networkId, aaaServer, venueFilterQuery } = params;
        const sanitize = (val: string) => val.replace(/'/g, "''");
        ssid = sanitize(ssid);
        const filterClause = aaaServer ? `and aaa_server = '${sanitize(aaaServer)}'` : '';
        if (diffDays == 0)
            return `
            with res as (
            select timestamp as label, coalesce(aaa_rtt_min, 0) as aaa_rtt_min, coalesce(aaa_rtt_max, 0) as aaa_rtt_max, coalesce(aaa_rtt_avg, 0) as aaa_rtt_avg
            from (
                select coalesce(min(aaa_rtt_min), 0) as aaa_rtt_min,
                coalesce(max(aaa_rtt_max), 0) as aaa_rtt_max,
                coalesce(avg(aaa_rtt_avg), 0) as aaa_rtt_avg,
                date_bin('${frequency}', ${bucketName}, '${startDate}') as timestamp from aaa_avg_30_m where network_id = ${networkId} and org_id = ${orgId} and ssid = '${ssid}' ${filterClause} ${venueFilterQuery} and ${bucketName} >= '${startDate}' and ${bucketName} <= '${endDate}' group by timestamp
            ) as graph_data)
            select coalesce(res.aaa_rtt_min, 0) as aaa_rtt_min,
            coalesce(res.aaa_rtt_max, 0) as aaa_rtt_max,
            coalesce(res.aaa_rtt_avg, 0) as aaa_rtt_avg,
            interval as label
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval
            left join res on (res.label = interval) order by interval
            `
        else
            return `
            with res as(
                select
                coalesce(min(aaa_rtt_min), 0) as aaa_rtt_min,
                coalesce(max(aaa_rtt_max), 0) as aaa_rtt_max,
                coalesce(avg(aaa_rtt_avg), 0) as aaa_rtt_avg,
                date_bin('1 day', bucket_30_m,'${startDate}') as label
                from aaa_avg_30_m where network_id = ${networkId} and org_id = ${orgId} and ssid = '${ssid}' ${filterClause} ${venueFilterQuery} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
            ),
             ideal_series as (
                 SELECT * from generate_series(
                    '${startDate}',
                    '${endDate}', INTERVAL '1 day'
                  )
             )
             select generate_series as label,
             coalesce(aaa_rtt_min, 0) as aaa_rtt_min,
             coalesce(aaa_rtt_max, 0) as aaa_rtt_max,
             coalesce(aaa_rtt_avg, 0) as aaa_rtt_avg
             from ideal_series ids
                          left join res vs
                          on(vs.label = ids.generate_series)
                            order by ids.generate_series asc
            `
    }

    getDistinctAaaServersForOrg(params: any) {
        let { startDate, endDate, orgId, ssid, networkId, venueFilterQuery } = params;
        const sanitize = (val: string) => val.replace(/'/g, "''");
        ssid = sanitize(ssid);
        return `
            select distinct aaa_server, lower(aaa_server) as aaa_server_lower from aaa_avg_30_m
            where network_id = ${networkId} and org_id = ${orgId} and ssid = '${ssid}' ${venueFilterQuery}
            and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            order by aaa_server_lower asc
        `
    }
}
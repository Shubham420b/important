import { injectable, BindingScope } from "@loopback/core";

@injectable({ scope: BindingScope.SINGLETON })
export class InfraGraphQueryBuilder {
    getUptimeTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (select avg(avg_uptime*100/(60*30)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data;
                `
            else
                return `
                select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2)::INT end,0) as avg_uptime from (select avg(avg_uptime*100/(60*60*24)) as avg_uptime, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data;
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2) end,0)::INT as avg_uptime from (select avg(avg_uptime*100/(60*30)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, ${startDate}) as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data)
                select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                 `
            else
                return `
                with res as (select timestamp as label, coalesce(case when avg_uptime > 100 then 100 else round(avg_uptime,2)::INT end,0) as avg_uptime from (select avg(avg_uptime*100/(60*60*24)) as avg_uptime, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data)
                select coalesce(res.avg_uptime,0) as avg_uptime, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
        }
    }

    getRebootTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data;
                `
            else
                return `
                select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data;
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (
                select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data)
                select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
            else
                return `
                with res as (
                select timestamp as label, total_reboot from (select coalesce(sum(total_reboot),0)::INT as total_reboot, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from ${table_name} where device_serial = '${device_serial}' and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp) as graph_data)
                select coalesce(res.total_reboot,0) as total_reboot, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
        }
    }

    getMemoryTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, round(avg_used_memory::numeric,2)::DOUBLE PRECISION as used_memory from (
                select coalesce(sum(avg_used_memory),0)::DOUBLE PRECISION as avg_used_memory, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data;
                `
            else
                return `
                with res as(
                    select
                    avg(avg_used_memory) as used_memory,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(case when used_memory >= 100 then 100 else round(used_memory::numeric,2)::DOUBLE PRECISION end,0) as used_memory
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (
                select timestamp as label, round(avg_used_memory::numeric,2)::DOUBLE PRECISION as used_memory from (
                    select coalesce(sum(avg_used_memory),0)::DOUBLE PRECISION as avg_used_memory, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data)
                select coalesce(res.used_memory,0) as used_memory, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
            else
                return `
                with res as(
                    select
                    avg(avg_used_memory) as used_memory,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(case when used_memory >= 100 then 100 else round(used_memory::numeric,2)::DOUBLE PRECISION end,0) as used_memory
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        }
    }

    getLoadTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, case when avg_load >= 100 then 100 else round(avg_load::numeric,2)::DOUBLE PRECISION end as load from (
                    select coalesce(sum(avg_load),0) as avg_load, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data;
                `
            else
                return `
                with res as(
                    select
                    avg(avg_load) as load,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(case when load >= 100 then 100 else round(load::numeric,2)::DOUBLE PRECISION end,0) as load
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (
                select timestamp as label, case when avg_load >= 100 then 100 else round(avg_load::numeric,2)::DOUBLE PRECISION end as load,
                case when max_load >= 100 then 100 else round(max_load::numeric,2)::double precision end as max_load,
                case when min_load >= 100 then 100 else round(min_load::numeric,2)::double precision end as min_load
                from (
                    select coalesce(sum(avg_load),0) as avg_load,
                    coalesce(sum(min_load),0) as min_load,
                    coalesce(sum(max_load),0) as max_load,
                    date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data)
                select coalesce(res.load,0) as load,
                coalesce(res.min_load,0) as min_load,
                coalesce(res.max_load,0) as max_load,
                interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
            else
                return `
                with res as(
                    select
                    coalesce(avg(avg_load),0) as load,
                    coalesce(min(min_load),0) as min_load,
                    coalesce(max(max_load),0) as max_load,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(case when load >= 100 then 100 else round(load::numeric,2)::DOUBLE PRECISION end,0) as load,
                 coalesce(case when min_load >= 100 then 100 else round(min_load::numeric,2)::DOUBLE PRECISION end,0) as min_load,
                 coalesce(case when max_load >= 100 then 100 else round(max_load::numeric,2)::DOUBLE PRECISION end,0) as max_load
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        }
    }

    getTemperatureTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature from (
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data;
                `
            else
                return `
                with res as(
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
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
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (
                select timestamp as label, avg_temperature, min_temperature, max_temperature
                from (
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${device_serial}' as device_serial from ${table_name} where  device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data)
                select coalesce(avg_temperature, 0) as avg_temperature, coalesce(min_temperature, 0) as min_temperature, coalesce(max_temperature, 0) as max_temperature, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
            else
                return `
                with res as(
                    select round(coalesce(avg(avg_temperature), 0)::numeric, 2)::double precision as avg_temperature,
                    round(coalesce(min(min_temperature), 0)::numeric, 2)::double precision as min_temperature,
                    round(coalesce(max(max_temperature), 0)::numeric, 2)::double precision as max_temperature,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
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

    getUplinkTrafficTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id, uplink_name } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, rx_bytes, tx_bytes, device_serial from (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type ilike '${uplink_name}' group by timestamp) as graph_data;
                `
            else
                return `
                with res as(
                    select 
                    coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                    coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE '${uplink_name}' group by label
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
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                return `
                with res as (
                    select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select 
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(sum(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(sum(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        '${device_serial}' as device_serial,
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp 
                        from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type ilike '${uplink_name}' group by timestamp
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
            }
            else {
                var intervalInSeconds = 24*60*60
                return `
                with res as(
                    select 
                    coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                    coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                    coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                    coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                    coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                    coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                    coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                    coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                    '${device_serial}' as device_serial,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label 
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE '${uplink_name}' group by label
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

    getDownlinkTrafficTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id, uplink_name } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, rx_bytes, tx_bytes, device_serial from (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp) as graph_data;
                `
            else
                return `
                with res as(
                    select 
                    coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, 
                    coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0) {
                var intervalInSeconds = 30*60
                return `
                with res as (
                    select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select
                        coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(sum(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(sum(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        '${device_serial}' as device_serial,
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp 
                        from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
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
            }
            else {
                var intervalInSeconds = 24*60*60
                return `
                with res as(
                    select 
                    coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as total_rx_data, 
                    coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as total_tx_data, 
                    coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                    coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                    coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                    coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                    coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                    coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                    '${device_serial}' as device_serial,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label 
                    from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' and traffic_type LIKE 'down%' group by label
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

    getUserdeviceTrendForInfra(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, device_count::integer from (
                    select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${device_serial}' as device_serial from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data;
                `
            else
                return `
                    with res as(select  bucket_30_m,
                        unnest(mac_list) as mac
                        from ${table_name}  where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (diffDays == 0)
                return `
                with res as (select timestamp as label, device_count::integer from (
                    select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${device_serial}' as device_serial from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data)
                select coalesce(res.device_count,0) as device_count, interval as label 
                FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
                left join res on (res.label = interval) order by interval
                `
            else
                return `
                with res as(select  bucket_30_m,
                    unnest(mac_list) as mac
                    from ${table_name}  where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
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

    getUplinkQueryForInfra(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, uplink_name, macAddress, venueId, orgId } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return ` select timestamp as label, rx_bytes, tx_bytes, device_serial from (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type ilike '${uplink_name}' group by timestamp) as graph_data;`

        } else if (process.env.TIMESCALE_DB == 'false') {
            return `with res as (select timestamp as label, rx_bytes, tx_bytes, device_serial from 
            (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and 
            org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type ilike '${uplink_name}' group by timestamp) 
            as graph_data)
            select coalesce(res.tx_bytes,0) as tx_bytes, coalesce(res.rx_bytes,0) as rx_bytes, res.device_serial, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            left join res on (res.label = interval) order by interval`
        }
    }

    getDownlinkQueryForInfra(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, macAddress, venueId, orgId } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return ` select timestamp as label, rx_bytes, tx_bytes, device_serial from (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp) as graph_data;`

        } else if (process.env.TIMESCALE_DB == 'false') {
            return `with res as (select timestamp as label, rx_bytes, tx_bytes, device_serial from 
            (select coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, 
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and 
            org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp) 
            as graph_data)
            select coalesce(res.tx_bytes,0) as tx_bytes, coalesce(res.rx_bytes,0) as rx_bytes, res.device_serial, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            left join res on (res.label = interval) order by interval`
        }
    }

    getClientGraphForInfra(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, macAddress, venueId, orgId } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            select timestamp as label, device_count::integer from (
            select coalesce(sum(user_count),0) as device_count, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            ) as graph_data;
            `

        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            with res as (
            select timestamp as label, device_count::integer from (
                select coalesce(sum(user_count),0) as device_count, date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp, '${macAddress}' as device_serial from ${table_name} where device_serial = '${macAddress}' and org_id = ${orgId} and venue_id = ${venueId} and ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
            ) as graph_data)
            select coalesce(res.device_count,0) as device_count, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '${frequency}') as interval 
            left join res on (res.label = interval) order by interval
            `
        }
    }

    getTrafficGraphForMultipleInfras(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, infra, intervalInSeconds} = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `select 
			${table_name}.device_serial,
			coalesce(round(avg(avg_tx_bytes::numeric),2)::double precision,0)  as rx_bytes, 
			coalesce(round(avg(avg_rx_bytes::numeric),2)::double precision,0)  as tx_bytes, 
			time_bucket_gapfill('${frequency}', ${bucket_name}) as label
			from ${table_name}
			join ( select device_serial,venue_id from (values ${infra.join(',')}) as infra(device_serial, venue_id)) infra
			on (${table_name}.device_serial = infra.device_serial and ${table_name}.venue_id = infra.venue_id)
			where
			${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' 
			and traffic_type is not null
			group by label, ${table_name}.device_serial
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `with res as (select 
			${table_name}.device_serial,
			coalesce(avg(avg_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as rx_bytes,
            coalesce(avg(avg_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as tx_bytes, 
			date_bin('${frequency}', ${bucket_name}, '${startDate}') as label
			from ${table_name}
			join ( select device_serial,venue_id from (values ${infra.join(',')}) as infra(device_serial, venue_id)) infra
			on (${table_name}.device_serial = infra.device_serial and ${table_name}.venue_id = infra.venue_id)
			where
			${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' 
			and traffic_type is not null
			group by label, ${table_name}.device_serial
            order by label, ${table_name}.device_serial ),
            ideal_series as (
            select
            i.device_serial,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct device_serial from res) as i
            )
            select 
            ideal_series.interval as label,
            ideal_series.device_serial,
            coalesce(res.tx_bytes, 0) as tx_bytes,
            coalesce(res.rx_bytes, 0) as rx_bytes
            from ideal_series
            left join res on res.label = ideal_series.interval and res.device_serial = ideal_series.device_serial
            order by label, device_serial;
            `
        }
    }

    getClientGraphForMultipleInfras(params: any) {
        let { frequency, bucket_name, table_name, startDate, endDate, infra } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            with res as(select  bucket_30_m,
            unnest(mac_list) as mac,
            ${table_name}.device_serial
            from ${table_name}
            join ( select device_serial,venue_id from (values ${infra.join(',')}) as infra(device_serial, venue_id)) infra
            on (${table_name}.device_serial = infra.device_serial and ${table_name}.venue_id = infra.venue_id)
            where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            )
            select 
            device_serial,
            time_bucket_gapfill('${frequency}', ${bucket_name}) as label,
            coalesce(count(distinct mac), 0)::integer as device_count from res where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            group by label, device_serial
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            with res as(select  bucket_30_m,
                unnest(mac_list) as mac,
                ${table_name}.device_serial
                from ${table_name}
                join ( select device_serial,venue_id from (values ${infra.join(',')}) as infra(device_serial, venue_id)) infra
                on (${table_name}.device_serial = infra.device_serial and ${table_name}.venue_id = infra.venue_id)
                    where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            ),graph_data as(
            select 
            device_serial,
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label,
            coalesce(count(distinct mac), 0)::integer as device_count from res where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            group by label, device_serial
            order by label, device_serial),
            ideal_series as (
            select
            i.device_serial,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '${frequency}'
            ) as interval
            from (select distinct device_serial from graph_data) as i
            )
            select 
            ideal_series.interval as label,
            ideal_series.device_serial,
            coalesce(graph_data.device_count, 0) as device_count
            from ideal_series
            left join graph_data on graph_data.label = ideal_series.interval and graph_data.device_serial = ideal_series.device_serial
            order by label, device_serial;
            `
        }
    }

    getInfraPerPortTrafficTrend(macAddress:string, orgId:number, interval: number, startDate: string, endDate: string): string {
        // console.log(`Time Debug | getSwitchPerPortTrafficTrend | startDate: ${startDate}, endDate: ${endDate}}`)

        let bucket = 'timestamp'
        let tableName = `switch_port_stats_history`
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '2 hours' : '5 miuntes'

        let query = 
        `
            with data as (
                select mac_address as "macAddress", port,
                coalesce(round(sum(delta_rx::numeric),2)::double precision,0) as tx_bytes, 
                coalesce(round(sum(delta_tx::numeric),2)::double precision,0) as rx_bytes,
        
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    timestamp >= '${startDate}' and timestamp < ('${endDate}'::timestamp + interval '1 minute')
                group by port, mac_address, label
            ),
            ports as (
                SELECT DISTINCT port FROM data
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, '${frequency}') AS bucket
            )
            select 
                ports.port,
                time_buckets.bucket as label,
                coalesce(data.tx_bytes, 0) as tx_bytes,
                coalesce(data.rx_bytes, 0) as rx_bytes
            from ports
            cross join time_buckets
            left join data 
            ON 
                ports.port = data.port 
                and date_bin('${frequency}', data.label, '${startDate}'::timestamp) = time_buckets.bucket
            group by 
                ports.port, time_buckets.bucket, tx_bytes, rx_bytes
            order by 
                ports.port, time_buckets.bucket;

        `
        // console.log(query)
        return query
    }

    getInfraPerPortErrorTrend(macAddress:string, orgId:number, interval: number, startDate: string, endDate: string): string {
        // console.log(`Time Debug | getSwitchPerPortTrafficTrend | startDate: ${startDate}, endDate: ${endDate}}`)

        let bucket = 'timestamp'
        let tableName = `switch_port_stats_history`
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '2 hours' : '5 miuntes'

        let query = 
        `
            with data as (
                select mac_address as "macAddress", port,
                coalesce(round(sum(rx_error::numeric),2)::double precision,0) as rx_error, 
                coalesce(round(sum(tx_error::numeric),2)::double precision,0) as tx_error,
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    timestamp >= '${startDate}' and timestamp < ('${endDate}'::timestamp + interval '1 minute')
                group by port, mac_address, label
            ),
            ports as (
                SELECT DISTINCT port FROM data
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, '${frequency}') AS bucket
            )
            select 
                ports.port,
                time_buckets.bucket as label,
                coalesce(data.tx_error, 0) as tx_error,
                coalesce(data.rx_error, 0) as rx_error
            from ports
            cross join time_buckets
            left join data 
            ON 
                ports.port = data.port 
                and date_bin('${frequency}', data.label, '${startDate}'::timestamp) = time_buckets.bucket
            group by 
                ports.port, time_buckets.bucket, tx_error, rx_error
            order by 
                ports.port, time_buckets.bucket;

        `
        // console.log(query)
        return query
    }

    getInfraPortNetworkTraffic (macAddress:string, port:string, orgId:number, interval: number, startDate: string, endDate: string, tableName: string) {
        
        let bucket = 'timestamp'
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '30 minutes' : '5 minutes'
        
        let query = 
        `
            with data as (
                select
                coalesce(round(sum(delta_rx::numeric),2)::double precision,0) as tx_bytes, 
                coalesce(round(sum(delta_tx::numeric),2)::double precision,0) as rx_bytes,
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    port = '${port}' and
                    timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by port, mac_address, label
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp - interval '${frequency}', '${frequency}') AS bucket
            )
            select time_buckets.bucket as label,
            coalesce(rx_bytes,0) as rx_bytes, coalesce(tx_bytes,0) as tx_bytes
            from time_buckets left join data on (label = bucket)
            order by time_buckets.bucket asc
        `
        return query
    }

    getInfraPortPacketDropped (macAddress:string, port:string, orgId:number, interval: number, startDate: string, endDate: string, tableName: string) {
        
        let bucket = 'timestamp'
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '30 minutes' : '5 minutes'
        
        let query = 
        `
            with data as (
                select
                coalesce(round(sum(rx_dropped::numeric),2)::double precision,0) as rx_dropped, 
                coalesce(round(sum(tx_dropped::numeric),2)::double precision,0) as tx_dropped,
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    port = '${port}' and
                    timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by port, mac_address, label
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp - interval '${frequency}', '${frequency}') AS bucket
            )
            select time_buckets.bucket as label,
            coalesce(rx_dropped,0) as rx_dropped, coalesce(tx_dropped,0) as tx_dropped
            from time_buckets left join data on (label = bucket)
            order by time_buckets.bucket asc
        `
        return query
    }

    getInfraPortError (macAddress:string, port:string, orgId:number, interval: number, startDate: string, endDate: string, tableName: string) {
        
        let bucket = 'timestamp'
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '30 minutes' : '5 minutes'
        
        let query = 
        `
            with data as (
                select
                coalesce(round(sum(rx_error::numeric),2)::double precision,0) as rx_error, 
                coalesce(round(sum(tx_error::numeric),2)::double precision,0) as tx_error,
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    port = '${port}' and
                    timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by port, mac_address, label
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp - interval '${frequency}', '${frequency}') AS bucket
            )
            select time_buckets.bucket as label,
            coalesce(rx_error,0) as rx_error, coalesce(tx_error,0) as tx_error
            from time_buckets left join data on (label = bucket)
            order by time_buckets.bucket asc
        `
        return query
    }

    getInfraPortPackets (macAddress:string, port:string, orgId:number, interval: number, startDate: string, endDate: string, tableName: string) {
        
        let bucket = 'timestamp'
        let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '30 minutes' : '5 minutes'
        
        let query = 
        `
            with data as (
                select
                coalesce(round(sum(delta_rx_packets::numeric),2)::double precision,0) as rx_packets, 
                coalesce(round(sum(delta_tx_packets::numeric),2)::double precision,0) as tx_packets,
                date_bin('${frequency}', ${bucket}, '${startDate}') as label 
                from ${tableName}
                where 
                    mac_address = '${macAddress}' and 
                    org_id = ${orgId} and 
                    port = '${port}' and
                    timestamp >= '${startDate}' and timestamp <= '${endDate}'
                group by port, mac_address, label
            ),
            time_buckets as (
                SELECT generate_series('${startDate}'::timestamp, '${endDate}'::timestamp - interval '${frequency}', '${frequency}') AS bucket
            )
            select time_buckets.bucket as label,
            coalesce(rx_packets,0) as rx_packets, coalesce(tx_packets,0) as tx_packets
            from time_buckets left join data on (label = bucket)
            order by time_buckets.bucket asc
        `
        return query
    }

    infraChannelUtilization(params: any){
        let {macAddress, band, startDate, endDate, diffDays, orgId} = params
        let query = ''
        if(diffDays == 0) {
            query = 
            `
            with res as (
                select bucket_30_m as label, channels,
                (CASE WHEN active_ms = 0 OR active_ms IS NULL THEN 0 ELSE (busy_ms/active_ms * 100) END)::double precision as total_util_pct,
                (CASE WHEN active_ms = 0 OR active_ms IS NULL THEN 0 ELSE ((busy_rx_ms + busy_tx_ms) / active_ms) * 100 END)::double precision as ap_util_pct
                from radio_survey_30_m 
                where mac_address = '${macAddress}' and band = '${band}' and org_id = ${orgId}
                and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            ),
            ideal_series as (
                SELECT * from generate_series(
                    '${startDate}'::timestamp,
                    '${endDate}'::timestamp, INTERVAL '30 minutes'
                )
            )
            select generate_series as label, 
            coalesce(total_util_pct, 0) as total_util_pct,
            coalesce(ap_util_pct, 0) as ap_util_pct,
            channels
            from ideal_series ids
            left join res vs
            on(vs.label = ids.generate_series)
            order by ids.generate_series asc
            `
        } else {
            query = 
            `
            with res as (
                select bucket_30_m, org_id, venue_id, infra_id, busy_ms, active_ms, busy_rx_ms, busy_tx_ms, channels
                from radio_survey_30_m 
                where mac_address = '${macAddress}' and band = '${band}' and org_id = ${orgId}
                and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            ),
            data as (
                select date_bin('1 day', bucket_30_m, '${startDate}') as label,
                sum(busy_ms) as busy_ms,
                sum(active_ms) as active_ms,
                sum(busy_tx_ms) as busy_tx_ms,
                sum(busy_rx_ms) as busy_rx_ms
                from res
                group by label
            ),
            calculated_data as (
                select label, 
                (CASE WHEN active_ms = 0 OR active_ms IS NULL THEN 0 ELSE (busy_ms/active_ms * 100) END)::double precision as total_util_pct,
                (CASE WHEN active_ms = 0 OR active_ms IS NULL THEN 0 ELSE ((busy_rx_ms + busy_tx_ms) / active_ms) * 100 END)::double precision as ap_util_pct
                from data
            ),
            channel_list as (
                select unnest(channels) as channels, bucket_30_m
                from res
            ),
            channels as(
                select
                date_bin('1 day', bucket_30_m, '${startDate}') as label,
                    array_agg(distinct channels) as channels 
                    from channel_list
                    group by label
            ),
            ideal_series as (
                SELECT * from generate_series(
                    '${startDate}'::timestamp,
                    '${endDate}'::timestamp, INTERVAL '1 day'
                )
            )
            select generate_series as label, coalesce(total_util_pct,0) as total_util_pct, coalesce(ap_util_pct,0) as ap_util_pct, ch.channels
            from ideal_series ids
            left join calculated_data cd on(cd.label = ids.generate_series)
            left join channels ch on(ch.label = ids.generate_series)
            order by ids.generate_series asc
            `
        }
        return query
    }

    getCloudConnectivityForMultipleInfras(params: any) {
        let { frequency, bucket_name, table_name, infraIds, startDate, endDate} = params;
        let query = 
        `
         with res as (
            select 
            infra.infra_item_id,
            sum(total_time) as "totalTime",
            sum(connected_time) as "connectedTime",
            date_bin('${frequency}', ${bucket_name}, '${startDate}') as label 
            from "Infrastructure" infra left join ${table_name} connection on (
                infra.mac_address = connection.device_serial and infra.venue_id = connection.venue_id
            )
            where infra.infra_item_id in (${infraIds}) and  
                ${bucket_name} >= '${startDate}' and 
                ${bucket_name} < '${endDate}'
                group by label, infra.infra_item_id),
            ideal_series as (
            select
            o.infra_item_id,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp - interval '1 day',
            interval '${frequency}'
            ) as interval
            from (select distinct infra_item_id from res) as o
            )
            select 
            ideal_series.interval as label,
            ideal_series.infra_item_id,
            coalesce(res."connectedTime", 0)::double precision as "connectedTime",
            coalesce(round((res."connectedTime"::numeric/res."totalTime"::numeric)*100, 0),0)::double precision as "percentageConnected"
            from ideal_series
            left join res on res.label = ideal_series.interval and res.infra_item_id = ideal_series.infra_item_id
            order by label, infra_item_id;
        `
        return query
    }

    getTemperatureForInfras(params: any) {
        let {infraIds} = params;
        return `
            with infra as (
                select i.infra_item_id as infra_id, i.venue_id, i.org_id, it.min_threshold, it.throttling_threshold, it.danger_threshold 
                from "Infrastructure" i left join "InfraType" it on i.infra_type_id = it.infra_type_id
                where i.is_active = true and i.infra_item_id in (${infraIds.join(',')})
            )

            select i.infra_id, 
            coalesce(isr.temperature, 0) as temperature,
            case when isr.temperature >= i.danger_threshold then 3
            when isr.temperature >= i.throttling_threshold then 2
            else 1 end as severity
            from infra i left join infra_stats_realtime isr on i.infra_id = isr.infra_id and i.venue_id = isr.venue_id and i.org_id = isr.org_id
        `;
    }

    getSpeedForInfras(params: any) {
        let {infraIds} = params;
        return `
            select distinct on (infra_id) infra_id, speed
            from infra_stats_realtime
            where infra_id in (${infraIds.join(',')})
            order by infra_id, timestamp desc
        `;
    }

    getConnectedToForInfras(params: any) {
        let {macAddresses} = params;
        return `
            WITH latest_connections AS (
                SELECT DISTINCT ON (dm.device_mac)
                    dm.device_mac,
                    dm.port,
                    dm.connected_to_mac,
                    dm.timestamp,
                    dm.is_uplink_port
                FROM device_mapping dm
                WHERE dm.device_mac in (${macAddresses.join(',')})
                    AND dm.is_uplink_port = false
                ORDER BY dm.device_mac, dm.timestamp DESC
            )
            SELECT 
                lc.device_mac,
                lc.port,
                lc.connected_to_mac as connected_to,
                i.infra_item_id as connected_infra_id,
                i.infra_display_name as infra_name,
                i.infra_type as model,
                i.type as type,
                i.infra_category as infra_category,
                i.status as status,
                i.org_id
            FROM latest_connections lc
            LEFT JOIN "Infrastructure" i ON lc.connected_to_mac = i.mac_address
            LEFT JOIN "Infrastructure" i_source ON lc.device_mac = i_source.mac_address
            LEFT JOIN "Venue" v ON i.venue_id = v.venue_id
            LEFT JOIN "Venue" v_source ON i_source.venue_id = v_source.venue_id
            WHERE i.is_active = true
                AND v.site_id = v_source.site_id
        `;
    }
}
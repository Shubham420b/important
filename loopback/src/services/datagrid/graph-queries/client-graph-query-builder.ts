import { injectable, BindingScope } from "@loopback/core";

@injectable({ scope: BindingScope.SINGLETON })
export class ClientGraphQueryBuilder {

    getTrafficTrendForClient(params: any) {
        let { diffDays, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset, mac, ssid_check, lastHour } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, tx_bytes, rx_bytes from (
                    select coalesce(round(sum(avg_delta_tx::numeric),4)::double precision,0) as tx_bytes,
                    coalesce(round(sum(avg_delta_rx::numeric),4)::double precision,0) as rx_bytes,
                    time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from "${table_name}" where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' ${ssid_check}  group by timestamp
                ) as graph_data
                `
            else
                return `
                with res as(
                    select 
                    coalesce(round(sum(avg_delta_tx::numeric),4)::double precision,0) as tx_bytes, 
                    coalesce(round(sum(avg_delta_rx::numeric),4)::double precision,0) as rx_bytes, 
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label 
                    from ${table_name} where mac = '${mac}' and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' ${ssid_check} group by label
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
            if (lastHour) {
                var intervalInSeconds = 60
                return `
                with res as (
                    select timestamp as label, rx_rate, tx_rate from (
                        select 
                        coalesce((delta_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as rx_rate,
                        coalesce((delta_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as tx_rate,
                        timestamp from client_stats_history where mac = '${mac}' and timestamp >= now() - interval '1 hour' ${ssid_check}
                        ) as graph_data
                    )
                    select label,
                    coalesce(rx_rate,0) as rx_rate, 
                    coalesce(tx_rate,0) as tx_rate
                    FROM res order by label
                `
            }
            else if (diffDays == 0) {
                var intervalInSeconds = 30 * 60
                return `
                with res as (
                    select timestamp as label, total_rx_data, total_tx_data, min_tx_rate, max_tx_rate, min_rx_rate, max_rx_rate, avg_tx_rate, avg_rx_rate from (
                        select 
                        coalesce(round(sum(avg_delta_rx::numeric),2)::double precision,0) as total_rx_data, 
                        coalesce(round(sum(avg_delta_tx::numeric),2)::double precision,0) as total_tx_data, 
                        coalesce(sum(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                        coalesce(sum(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                        coalesce(sum(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                        coalesce(sum(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                        coalesce(sum(avg_delta_tx::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                        coalesce(sum(avg_delta_rx::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                        date_bin('${frequency}', ${bucket_name}, '${startDate}') as timestamp from "${table_name}" where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' ${ssid_check}  group by timestamp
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
                    coalesce(round(sum(avg_delta_rx::numeric),2)::double precision,0) as total_rx_data, 
                    coalesce(round(sum(avg_delta_tx::numeric),2)::double precision,0) as total_tx_data, 
                    coalesce(min(min_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_rx_rate,
                    coalesce(max(max_rx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_rx_rate,
                    coalesce(min(min_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as min_tx_rate,
                    coalesce(max(max_tx_bytes::numeric*8)/${intervalInSeconds}::double precision, 0) as max_tx_rate,
                    coalesce(avg(avg_delta_tx::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_tx_rate,
                    coalesce(avg(avg_delta_rx::numeric*8)/${intervalInSeconds}::double precision, 0) as avg_rx_rate,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label 
                    from ${table_name} where mac = '${mac}' and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' ${ssid_check} group by label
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

    getTrafficTrendForClientForOneDay(params: any) {
        let { clientMac, trafficStartDate, trafficEndDate, startDate, endDate, intervalInSeconds} = params;
        if (process.env.TIMESCALE_DB == 'true') {
            return `
            select timestamp as label, tx_bytes, rx_bytes from (
            select coalesce(round(sum(avg_delta_tx::numeric),4)::double precision,0) as tx_bytes,
            coalesce(round(sum(avg_delta_rx::numeric),4)::double precision,0) as rx_bytes,
            time_bucket_gapfill('30 minutes', bucket_30_m) as timestamp from "traffic_avg_30_m_ue" where mac = '${clientMac}' and  bucket_30_m >= '${trafficStartDate}' and bucket_30_m <= '${trafficEndDate}' group by timestamp
            ) as graph_data
            `
        } else if (process.env.TIMESCALE_DB == 'false') {
            return `
            with res as (select timestamp as label, tx_bytes, rx_bytes from (
            select 
            coalesce(avg(avg_delta_tx::numeric*8)/${intervalInSeconds}::double precision, 0) as rx_bytes,
            coalesce(avg(avg_delta_rx::numeric*8)/${intervalInSeconds}::double precision, 0) as tx_bytes,
            date_bin('30 minutes', bucket_30_m, '${startDate}') as timestamp from "traffic_avg_30_m_ue" where mac = '${clientMac}' and  bucket_30_m >= '${trafficStartDate}' and bucket_30_m <= '${trafficEndDate}' group by timestamp
            ) as graph_data)
            select coalesce(res.tx_bytes,0) as tx_bytes, coalesce(res.rx_bytes,0) as rx_bytes, interval as label 
            FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes') as interval 
            left join res on (res.label = interval) order by interval
            `
        }
    }

    getPhyrateTrendForClient(params: any) {
        let { diffDays, mac, startDate, endDate, timezone_Offset, bucket_name, lastHour } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, tx_phy_avg,rx_phy_avg from (
                    select coalesce(round(avg(tx_phyrate_avg::numeric),4)::double precision,0) as tx_phy_avg,
                    coalesce(round(avg(rx_phyrate_avg::numeric),4)::double precision,0) as rx_phy_avg,
                    time_bucket_gapfill('30 minutes', bucket_30_m) as timestamp from traffic_avg_30_m_ue where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data
                `
            else
                return `
                with res as(
                    select
                    avg(tx_phyrate_avg) as tx_phy_avg,
                    avg(rx_phyrate_avg) as rx_phy_avg,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from traffic_avg_30_m_ue where mac = '${mac}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(round(tx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as tx_phy_avg,
                 coalesce(round(rx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as rx_phy_avg
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if (lastHour)
                return `
                with res as (select timestamp as label, tx_phy_rate, rx_phy_rate from (
                    select coalesce(round(tx_phy_rate::numeric,4)::double precision,0) as tx_phy_rate,
                    coalesce(round(rx_phy_rate::numeric,4)::double precision,0) as rx_phy_rate,
                    timestamp from client_stats_history where mac = '${mac}' and timestamp >= now() - interval '1 hour'
                ) as graph_data)
                 select label,
                 coalesce(round(tx_phy_rate::numeric,2)::DOUBLE PRECISION,0) as tx_phy_rate,
                 coalesce(round(rx_phy_rate::numeric,2)::DOUBLE PRECISION,0) as rx_phy_rate
                 from res
                 order by label asc
                `
            else if (diffDays == 0)
                return `
                with res as (select timestamp as label, tx_phy_avg, rx_phy_avg, min_tx_phyrate, max_tx_phyrate, min_rx_phyrate, max_rx_phyrate from (
                    select coalesce(round(avg(tx_phyrate_avg::numeric),4)::double precision,0) as tx_phy_avg,
                    coalesce(round(avg(rx_phyrate_avg::numeric),4)::double precision,0) as rx_phy_avg,
                    coalesce(round(min(min_tx_phyrate::numeric),4)::double precision,0) as min_tx_phyrate,
                    coalesce(round(max(max_tx_phyrate::numeric),4)::double precision,0) as max_tx_phyrate,
                    coalesce(round(min(min_rx_phyrate::numeric),4)::double precision,0) as min_rx_phyrate,
                    coalesce(round(max(max_rx_phyrate::numeric),4)::double precision,0) as max_rx_phyrate,
                    date_bin('30 minutes', bucket_30_m, '${startDate}') as timestamp from traffic_avg_30_m_ue where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data),
                ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '30 minutes'
                      )
                 )
                 select generate_series as label,
                 coalesce(round(tx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as tx_phy_avg,
                 coalesce(round(rx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as rx_phy_avg,
                 coalesce(round(min_tx_phyrate::numeric,4)::double precision,0) as min_tx_phyrate,
                 coalesce(round(max_tx_phyrate::numeric,4)::double precision,0) as max_tx_phyrate,
                 coalesce(round(min_rx_phyrate::numeric,4)::double precision,0) as min_rx_phyrate,
                 coalesce(round(max_rx_phyrate::numeric,4)::double precision,0) as max_rx_phyrate
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
            else
                return `
                with res as(
                    select
                    avg(tx_phyrate_avg) as tx_phy_avg,
                    avg(rx_phyrate_avg) as rx_phy_avg,
                    min(min_tx_phyrate) as min_tx_phyrate,
                    max(max_tx_phyrate) as max_tx_phyrate,
                    min(min_rx_phyrate) as min_rx_phyrate,
                    max(max_rx_phyrate) as max_rx_phyrate,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from traffic_avg_30_m_ue where mac = '${mac}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(round(tx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as tx_phy_avg,
                 coalesce(round(rx_phy_avg::numeric,2)::DOUBLE PRECISION,0) as rx_phy_avg,
                 coalesce(round(min_tx_phyrate::numeric,4)::double precision,0) as min_tx_phyrate,
                 coalesce(round(max_tx_phyrate::numeric,4)::double precision,0) as max_tx_phyrate,
                 coalesce(round(min_rx_phyrate::numeric,4)::double precision,0) as min_rx_phyrate,
                 coalesce(round(max_rx_phyrate::numeric,4)::double precision,0) as max_rx_phyrate
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        }
    }

    getRSSITrendForClient(params: any) {
        let { diffDays, mac, startDate, endDate, timezone_Offset, bucket_name, lastHour } = params;
        if (process.env.TIMESCALE_DB == 'true') {
            if (diffDays == 0)
                return `
                select timestamp as label, rssi_avg from (
                    select coalesce(round(avg(rssi_avg::numeric),4)::double precision,0) as rssi_avg,
                    time_bucket_gapfill('30 minutes', bucket_30_m) as timestamp from traffic_avg_30_m_ue where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data
                `
            else
                return `
                with res as(
                    select
                    avg(rssi_avg) as rssi_avg,
                    time_bucket('1 day', bucket_30_m,'${timezone_Offset} minutes'::INTERVAL) as label
                    from traffic_avg_30_m_ue where mac = '${mac}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(round(rssi_avg::numeric,2)::DOUBLE PRECISION,0) as rssi_avg
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        } else if (process.env.TIMESCALE_DB == 'false') {
            if(lastHour) 
                return `
                with res as (select timestamp as label, rssi from (
                  select coalesce(round(rssi::numeric,4)::double precision,0) as rssi,
                  timestamp from client_stats_history where mac = '${mac}' and timestamp >= now() - interval '1 hour'
                ) as graph_data)
                select label,
                coalesce(round(rssi::numeric,2)::DOUBLE PRECISION,0) as rssi
                from res
                order by label asc
                `
            else if (diffDays == 0)
                return `
                with res as (select timestamp as label, rssi_avg, min_rssi, max_rssi from (
                  select coalesce(round(avg(rssi_avg::numeric),4)::double precision,0) as rssi_avg,
                  coalesce(round(min(min_rssi::numeric),4)::double precision,0) as min_rssi,
                  coalesce(round(max(max_rssi::numeric),4)::double precision,0) as max_rssi,
                 date_bin('30 minutes', bucket_30_m, '${startDate}') as timestamp from traffic_avg_30_m_ue where mac = '${mac}' and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' group by timestamp
                ) as graph_data),
                ideal_series as (
                 SELECT * from generate_series(
                    '${startDate}',
                    '${endDate}', INTERVAL '30 minutes'
                  )
                )
                select generate_series as label,
                coalesce(round(rssi_avg::numeric,2)::DOUBLE PRECISION,0) as rssi_avg,
                coalesce(round(min_rssi::numeric,2)::DOUBLE PRECISION,0) as min_rssi,
                coalesce(round(max_rssi::numeric,2)::DOUBLE PRECISION,0) as max_rssi
                from ideal_series ids
                left join res vs
                on(vs.label = ids.generate_series)
                order by ids.generate_series asc
                `
            else
                return `
                with res as(
                    select
                    avg(rssi_avg) as rssi_avg,
                    min(min_rssi) as min_rssi,
                    max(max_rssi) as max_rssi,
                    date_bin('1 day', bucket_30_m,'${startDate}') as label
                    from traffic_avg_30_m_ue where mac = '${mac}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' group by label
                ),
                 ideal_series as (
                     SELECT * from generate_series(
                        '${startDate}',
                        '${endDate}', INTERVAL '1 day'
                      )
                 )
                 select generate_series as label,
                 coalesce(round(rssi_avg::numeric,2)::DOUBLE PRECISION,0) as rssi_avg,
                 coalesce(round(min_rssi::numeric,2)::DOUBLE PRECISION,0) as min_rssi,
                 coalesce(round(max_rssi::numeric,2)::DOUBLE PRECISION,0) as max_rssi
                 from ideal_series ids
                              left join res vs
                              on(vs.label = ids.generate_series)
                                order by ids.generate_series asc
                `
        }
    }
}
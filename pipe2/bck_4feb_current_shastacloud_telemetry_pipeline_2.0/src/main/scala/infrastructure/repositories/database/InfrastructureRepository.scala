package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.slf4j.Logger
import org.apache.spark.sql.{DataFrame, SparkSession}
import di.{ConfigModule, InfraModule}
import utils.logging.PipelineLoggerExtensions.RichLogger

import shasta.telemetry.datapipeline.utils.common.TimeBucket
import java.sql.Time
import software.amazon.awssdk.services.codedeploy.model.TimeBasedCanary

trait InfrastructureRepository {
  def fetchCurrentInfraState: DataFrame
  def fetchHistoricalInfraStats(timeBoundaries: TimeBucket): DataFrame
  def fetchInfraStatusByVenue: DataFrame
  def fetchHistoricalInfraState(lowerBoundString: String): DataFrame
  def fetchEnabledInfraState: DataFrame
  def fetchHistoricalInfraStateCGW: DataFrame
  def fetchHistoricalInfraStateCGWByWindow(timeBoundaries: TimeBucket): DataFrame
  def fetchInfraBssidMapping: DataFrame
  def fetchInfraConnectivity(timeBoundaries: TimeBucket): DataFrame
}

final class InfrastructureRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
) extends InfrastructureRepository {
  val log: Logger = configModule.log.forName("[InfraRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchEnabledInfraState: DataFrame = {
    val dbQuery =
      """(
        |SELECT 
        |       infra_table.org_id, 
        |       infra_table.venue_id,
        |       infra_table.infra_item_id as infra_id, 
        |       infra_table.mac_address, 
        |       infra_table.infra_display_name as infra_name,
        |       infra_table.first_connected_at,
        |       infra_table.last_connected_at,
        |       infra_table.last_disconnected_at,
        |       infra_table.created_at as created_at,
        |       infra_table.status as infra_status,
        |       infra_table.infra_category,
        |       infra_table.infra_type_id,
        |       infra_table.type as infra_type,
        |       infra_table.real_infra as is_real
        |FROM 
        |       public."Infrastructure" as infra_table
        |LEFT JOIN public."Organization" as org_table ON (infra_table.org_id = org_table.org_id)
        |WHERE infra_table.is_active = true 
        |  AND infra_table.enabled = true 
        |  AND org_table.org_type_id != 4
        |) AS infra_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "Infrastructure"
    )
  }

  override def fetchHistoricalInfraState(
    lowerBoundString: String
  ): DataFrame = {
    val dbQuery =
      f"""(
        |with v as (
        |  select infra_item_id as infra_id, 
        |         public."Infrastructure".mac_address, 
        |         public."Infrastructure".org_id, 
        |         public."Infrastructure".venue_id
        |  from public."Infrastructure" 
        |  left join public."Organization" on (public."Infrastructure".org_id = public."Organization".org_id)
        |  where public."Infrastructure".is_active = true 
        |    and public."Infrastructure".enabled = true 
        |    and public."Organization".org_type_id != 4 
        |    and public."Infrastructure".first_connected_at is not null
        |),
        |latest_connection as (
        |  select distinct on (device_serial) *
        |  from device_connection
        |  where org_id is not null 
        |    and timestamp < '${lowerBoundString}'::timestamp 
        |    and timestamp >= '${lowerBoundString}'::timestamp - INTERVAL '5 minutes'
        |  order by device_serial, timestamp desc
        |)
        |select v.mac_address as device_serial, 
        |       coalesce(dc.device_status, 'disconnected') as device_connection_status, 
        |       dc.timestamp
        |from v
        |left join latest_connection dc on v.mac_address = dc.device_serial
        |order by dc.timestamp desc
        |) as device_connection""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "device_connection"
    )
  }

  override def fetchInfraStatusByVenue: DataFrame = {
    val dbQuery =
      """(
        |SELECT
        |    venue_table.venue_id,
        |    venue_table.org_id,
        |    COUNT(CASE WHEN infra_table.status = 'connected' AND infra_table.is_active = TRUE THEN 1 END) AS online_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'disconnected' AND infra_table.is_active = TRUE THEN 1 END) AS offline_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'pending' AND infra_table.is_active = TRUE THEN 1 END) AS pending_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'demo' AND infra_table.is_active = TRUE THEN 1 END) AS demo_infra_count
        |FROM
        |    public."Venue" venue_table
        |LEFT JOIN
        |    public."Infrastructure" infra_table ON venue_table.venue_id = infra_table.venue_id 
        |                                        AND venue_table.org_id = infra_table.org_id
        |WHERE
        |    venue_table.is_active = TRUE
        |GROUP BY
        |    venue_table.venue_id,
        |    venue_table.org_id
        |) AS infra_trend_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "Infrastructure"
    )
  }

  override def fetchHistoricalInfraStats(
      timeBoundaries: TimeBucket
  ): DataFrame = {
    val dbQuery =
      s"""(
        |SELECT
        |    timestamp,
        |    venue_id,
        |    device_serial,
        |    uptime_delta,
        |    uptime
        |FROM
        |    infra_stats_history
        |WHERE
        |    timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
        |) AS infra_stats_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "infra_stats_history"
    )
  }

  override def fetchCurrentInfraState: DataFrame = {
    val dbQuery =
      f"""(
        |SELECT
        |   org_id,
        |   venue_id,
        |   infra_item_id as infra_id,
        |   mac_address,
        |   infra_display_name as name,
        |   infra_category,
        |   infra_type_id,
        |   type as infra_type,
        |   real_infra as is_real,
        |   rf_profile_id,
        |   case 
        |         when infra_category = 1 then ap_profile_id
        |         when infra_category = 2 then switch_profile_id
        |   end as ap_profile_id,
        |   case 
        |       when status = 'connected' then true
        |       else false
        |   end as is_connected,
        |   status as last_state,
        |   last_connected_at as last_connected_ts,
        |   last_disconnected_at as last_disconnected_ts
        |FROM 
        |   public."Infrastructure"
        |WHERE 
        |   is_active = true
        |) AS infra_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "Infrastructure"
    )
  }

  override def fetchHistoricalInfraStateCGW: DataFrame = {
    val dbQuery =
      f"""(
         |WITH ranked AS (
         |  SELECT
         |    org_id,
         |    device_serial,
         |    device_status,
         |    ROW_NUMBER() OVER (PARTITION BY device_serial ORDER BY timestamp DESC) AS rn
         |  FROM infra_connection_history
         |)
         |SELECT
         |  org_id,
         |  COUNT(*) AS num_access_points_online,
         |  0 AS num_switches_online,
         |  ARRAY_AGG(device_serial ORDER BY device_serial) AS infra_list
         |FROM ranked
         |WHERE rn = 1
         |  AND device_status = 'connected'
         |GROUP BY org_id
         |ORDER BY org_id
         |) as infra_connection_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "infra_connection_history"
    )
  }

  override def fetchHistoricalInfraStateCGWByWindow(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      f"""(
          | SELECT
          |*
          |FROM
          | infra_connection_history
          |WHERE
          | venue_id is not null
          | AND org_id is not null
          | AND timestamp >= '${timeBoundaries.lowerBoundString}'::timestamp
          | AND timestamp < '${timeBoundaries.upperBoundString}'::timestamp
          |) AS infra_connection_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "infra_connection_history"
    )
  }

  override def fetchInfraBssidMapping: DataFrame = {
    val dbQuery =
      """(
        |SELECT
        |     ib.*, i.status
        |FROM
        |     infra_bssid_mapping as ib
        |JOIN public."Infrastructure" as i
        |     ON ib.mac_address = i.mac_address
        |WHERE
        |     i.is_active = true
        |) AS infra_bssid_mapping_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "infra_bssid_mapping"
    )
  }



override def fetchInfraConnectivity(timeBoundaries: TimeBucket): DataFrame = {
  val dbQuery = 
    f"""(
    |WITH params AS (
    |SELECT 
    |    '${timeBoundaries.lowerBoundString}'::timestamp AS ws,
    |    '${timeBoundaries.lowerBoundString}'::timestamp 
    |     + ('30'::text || ' minutes')::interval   AS we
    |),
    | 
    |active AS (
    |    SELECT
    |        mac_address AS device_serial,
    |        org_id,
    |        venue_id,
    |        status AS curr_status,
    |        first_connected_at
    |    FROM public."Infrastructure"
    |    WHERE is_active = true
    |      AND status IN ('connected', 'disconnected')
    |),
    |
    |window_events AS (
    |    SELECT DISTINCT ON (h.device_serial, h.timestamp)
    |        h.device_serial,
    |        h.timestamp AS ts,
    |        h.device_status as status
    |    FROM infra_connection_history h
    |    INNER JOIN active a USING (device_serial)
    |    WHERE h.timestamp >= (SELECT ws FROM params)
    |      AND h.timestamp <  (SELECT we FROM params)
    |    ORDER BY h.device_serial, h.timestamp, h.device_status
    |),
    |
    |first_event AS (
    |    SELECT DISTINCT ON (device_serial)
    |           device_serial,
    |           ts AS first_ts,
    |           status AS first_status
    |    FROM window_events
    |    ORDER BY device_serial, ts
    |),
    |
    |all_events AS (
    |    SELECT
    |        a.device_serial,
    |        p.ws AS ts,
    |        CASE
    |            WHEN f.first_status IS NULL THEN COALESCE(a.curr_status, 'disconnected')
    |            WHEN f.first_status = 'connected' THEN 'disconnected'
    |            WHEN f.first_status = 'disconnected' THEN 'connected'
    |        END AS status,
    |        TRUE AS synthetic
    |    FROM active a
    |    CROSS JOIN params p
    |    LEFT JOIN first_event f USING (device_serial)
    |
    |    UNION ALL
    |
    |    SELECT
    |        device_serial,
    |        ts,
    |        status,
    |        FALSE AS synthetic
    |    FROM window_events
    |),
    |
    |ordered AS (
    |    SELECT
    |        device_serial,
    |        ts,
    |        status,
    |        LEAD(ts) OVER (PARTITION BY device_serial ORDER BY ts) AS next_ts,
    |        (SELECT we FROM params) AS window_end
    |    FROM all_events
    |),
    |
    |intervals AS (
    |    SELECT
    |        device_serial,
    |        status,
    |        EXTRACT(EPOCH FROM (
    |            COALESCE(next_ts, window_end) - ts
    |        ))::bigint AS seconds
    |    FROM ordered
    |    WHERE ts < window_end
    |      AND COALESCE(next_ts, window_end) > ts
    |)
    | 
    |SELECT
    |    device_serial,
    |    org_id,
    |    venue_id,
    |    SUM(CASE WHEN status = 'connected' THEN seconds ELSE 0 END)::bigint AS connected_time,
    |    GREATEST(0, EXTRACT(EPOCH FROM ((SELECT we FROM params) - GREATEST((SELECT ws FROM params), first_connected_at))))::INT AS total_time
    |FROM intervals i
    |JOIN active USING (device_serial)
    |GROUP BY device_serial, org_id, venue_id, first_connected_at
    |ORDER BY connected_time DESC NULLS LAST
    |) AS connection_time_table""".stripMargin
        
  dbClient.readFromDatabase(
    dbQuery,
    "infra_connection_history"
    )
  }

  def fetchInfraConnectivityOld(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      f"""(
         |WITH active_infra AS (
         |  SELECT
         |    org_id,
         |    venue_id,
         |    mac_address AS device_serial,
         |    created_at
         |  FROM "Infrastructure"
         |  WHERE is_active = true
         |    AND status IN ('connected', 'disconnected')
         |),
         |
         |last_event_before_window AS (
         |  SELECT
         |    a.org_id,
         |    a.venue_id,
         |    a.device_serial,
         |    a.created_at,
         |    e.device_status,
         |    e.timestamp
         |  FROM active_infra a
         |  LEFT JOIN LATERAL (
         |    SELECT device_status, timestamp
         |    FROM infra_connection_history
         |    WHERE device_serial = a.device_serial
         |      AND org_id = a.org_id
         |      AND venue_id = a.venue_id
         |      AND timestamp < '${timeBoundaries.lowerBoundString}'::timestamp
         |      AND timestamp >= a.created_at
         |    ORDER BY timestamp DESC
         |    LIMIT 1
         |  ) e ON TRUE
         |),
         |
         |window_start_events AS (
         |  SELECT
         |    org_id,
         |    venue_id,
         |    device_serial,
         |    CASE
         |      WHEN device_status = 'connected' THEN 'connected'
         |      ELSE 'disconnected'
         |    END AS device_status,
         |    GREATEST(
         |      '${timeBoundaries.lowerBoundString}'::timestamp,
         |      created_at
         |    ) AS timestamp
         |  FROM last_event_before_window
         |),
         |
         |window_events AS (
         |  SELECT
         |    e.org_id,
         |    e.venue_id,
         |    e.device_serial,
         |    e.device_status,
         |    e.timestamp
         |  FROM infra_connection_history e
         |  JOIN active_infra a
         |    ON a.device_serial = e.device_serial
         |   AND a.org_id = e.org_id
         |   AND a.venue_id = e.venue_id
         |  WHERE e.timestamp >= GREATEST(
         |          '${timeBoundaries.lowerBoundString}'::timestamp,
         |          a.created_at
         |        )
         |    AND e.timestamp < '${timeBoundaries.upperBoundString}'::timestamp
         |),
         |
         |all_events AS (
         |  SELECT * FROM window_start_events
         |  UNION ALL
         |  SELECT * FROM window_events
         |),
         |
         |ordered_events AS (
         |  SELECT
         |    o.org_id,
         |    o.venue_id,
         |    o.device_serial,
         |    o.device_status,
         |    o.timestamp,
         |    COALESCE(
         |      LEAD(o.timestamp) OVER (
         |        PARTITION BY o.device_serial, o.org_id, o.venue_id
         |        ORDER BY o.timestamp
         |      ),
         |      '${timeBoundaries.upperBoundString}'::timestamp
         |    ) AS next_ts,
         |    a.created_at
         |  FROM all_events o
         |  JOIN active_infra a
         |    ON a.device_serial = o.device_serial
         |   AND a.org_id = o.org_id
         |   AND a.venue_id = o.venue_id
         |)
         |
         |SELECT
         |  org_id,
         |  venue_id,
         |  device_serial,
         |
         |  -- Connected time (event-based)
         |  SUM(
         |    CASE
         |      WHEN device_status = 'connected'
         |      THEN EXTRACT(EPOCH FROM (next_ts - timestamp))
         |      ELSE 0
         |    END
         |  )::INT AS connected_time,
         |
         |  -- Total time (existence-based)
         |  GREATEST(
         |    0,
         |    EXTRACT(
         |      EPOCH FROM (
         |        '${timeBoundaries.upperBoundString}'::timestamp
         |        - GREATEST(
         |            '${timeBoundaries.lowerBoundString}'::timestamp,
         |            created_at
         |          )
         |      )
         |    )
         |  )::INT AS total_time
         |
         |FROM ordered_events
         |GROUP BY
         |  org_id,
         |  venue_id,
         |  device_serial,
         |  created_at
         |) AS connection_time_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "infra_connection_history"
    )
  }
}

object InfrastructureRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): InfrastructureRepository =
    new InfrastructureRepositoryImpl(configModule, infraModule)
}

package shasta.telemetry.datapipeline
package core.udf

import org.slf4j.Logger
import java.util.Properties
import java.time.{LocalDateTime, ZoneOffset}
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.spark.sql.functions.{collect_list, struct, udf}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import software.amazon.awssdk.regions.Region

import di.Container
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import infrastructure.config.EnvConfig
import infrastructure.repositories.database.{DatabaseClient, DriverJdbcPool}
import infrastructure.messaging.kafka.MskBootstrapResolver

trait Transformation {
  def sendToKafka(record: String, topic: String): Unit
  def updateOnlineClient(df: DataFrame, currentOnlineDF: DataFrame): String
  def updateOfflineClient(df: DataFrame): String
  def insertRoamingEvent(df: DataFrame): String
  def sendToKafkaOnlineClientAP(onlineDF: DataFrame): String
  def sendToKafkaOfflineClientAP(offlineDF: DataFrame): String
}

final class TransformationImpl(container: Container) extends Transformation{
  val log: Logger = container.log.forName("[ClientsUdfAP]")
  val envConfig: EnvConfig = container.envConfig
  val dbPoolObject = new DriverJdbcPool(container.config)

  val kafkaBrokers: String = envConfig.KAFKA_TYPE match {
    case "msk" =>
      MskBootstrapResolver.resolve(
        envConfig.MSK_CLUSTER_ARN,
        Region.of(envConfig.REGION)
      )
    case "kafka" => envConfig.KAFKA_URL
    case other =>
      log.logError("Unsupported KAFKA_TYPE >> Type: {} (expected: msk or kafka)", other)
      throw new IllegalArgumentException(
        s"Unsupported KAFKA_TYPE='$other'. Expected 'msk' or 'kafka'."
      )
  }

  //  private val dbPoolObject = new DBPoolManager()
  private val props = new Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers)
  props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
  props.put(
    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
    "org.apache.kafka.common.serialization.StringSerializer"
  )
  props.put(
    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
    "org.apache.kafka.common.serialization.StringSerializer"
  )

//  props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "0")

  def sendToKafka(record: String, topic: String): Unit = {
    try {
      val producer = new KafkaProducer[String, String](props)
      val message = new ProducerRecord[String, String](topic, null, record)
      producer.send(message)
      producer.close()
    } catch {
      case e: Exception =>
        log.logError(
          """sendToKafka failed
            |  >> Topic: {}
            |  >> Error: {}""".stripMargin,
          topic,
          e.getMessage,
          e
        )
    }
  }

  def updateOnlineClient(df: DataFrame, currentOnlineDF: DataFrame): String = {
    try {
      if (df.isEmpty) {
        return ""
      }
      log.logDebug(
        "Processing online clients: count={}",
        df.count().asInstanceOf[AnyRef]
      )

      if (!currentOnlineDF.isEmpty) {
        sendToKafkaOnlineClientAP(currentOnlineDF)
      }

      val before = System.currentTimeMillis
      log.logDebug("Updating online clients in database")
      val table = "device_realtime_clients_new"
      val events_table = "userdevice_events"
      val onlineValues = df
        .collect()
        .map { row =>
          val timestamp = row.getAs[java.sql.Timestamp]("timestamp")
          val last_status_at = row.getAs[java.sql.Timestamp]("timestamp")
          val ip_address_ts = row.getAs[java.sql.Timestamp]("timestamp")
          val org_id = row.getAs[Int]("org_id")
          val venue_id = row.getAs[Int]("venue_id")
          val infra_id = row.getAs[Int]("infra_id")
          val device_serial = row.getAs[String]("device_serial")
          val userdevice_status = row.getAs[String]("userdevice_status")
          val vendor = row.getAs[String]("vendor") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val band = row.getAs[String]("band") match {
            case null  => "NULL"
            case value => s"'$value'"
          }
          val channel = row.getAs[String]("channel")
          val connected: Any = {
            val value = row.getAs[Long]("connected")
            if (value == 0) null else value
          }
          val rssi: Any = {
            val value = row.getAs[Int]("rssi")
            if (value == 0) "NULL::int" else value
          }
          val ssid = row.getAs[String]("ssid") match {
            case null  => "NULL"
            case value => s"'$value'"
          }
          val mac = row.getAs[String]("mac")
          val ipv4_addresses = row.getAs[String]("ipv4_addresses") match {
            case null => "NULL::text[]"
            case value =>
              val array: Array[String] = value.split(", ").map(_.trim)
              val ipv4_string: String =
                "ARRAY[" + array.map("'" + _ + "'").mkString(",") + "]"
              ipv4_string
          }
          val ipv6_addresses = row.getAs[String]("ipv6_addresses") match {
            case null => "NULL::text[]"
            case value =>
              val array: Array[String] = value.split(", ").map(_.trim)
              val ipv6_string: String =
                "ARRAY[" + array.map("'" + _ + "'").mkString(",") + "]"
              ipv6_string
          }
          val client_type = row.getAs[String]("client_type")
          val event_type = row.getAs[String]("event_type")
          val rx_phy_rate = row.getAs[Long]("rx_phy_rate")
          val tx_phy_rate = row.getAs[Long]("tx_phy_rate")
          val port = Option(row.getAs[String]("port"))
            .map("'" + _ + "'")
            .getOrElse("NULL")
          val network_id: String = row.getAs[String]("network_id") match {
            case s if s != null && s.length > 0 => s
            case _                              => "NULL::int"
          }
          val channel_width =
            Option(row.getAs[Int]("channel_width")).getOrElse("NULL::int")
          val vlan_id = Option(row.getAs[Int]("vlan_id")).getOrElse("NULL::int")
          val aaa_server = row.getAs[String]("aaa_server") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val aaa_port =
            Option(row.getAs[Int]("aaa_port")).getOrElse("NULL::int")
          val aaa_username = row.getAs[String]("aaa_username") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val aaa_replymsg = row.getAs[String]("aaa_replymsg") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val aaa_rtt = Option(row.getAs[Int]("aaa_rtt")).getOrElse("NULL::int")
          val aaa_attributes = row.getAs[String]("aaa_attributes") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val aaa_vlan_id = row.getAs[String]("aaa_vlan_id") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }

          s"""('$timestamp', '$last_status_at', '$ip_address_ts', $org_id, $venue_id, $infra_id,'$device_serial', '$userdevice_status', $vendor, $band, $channel, $connected, $rssi, $ssid, '$mac', $ipv4_addresses, $ipv6_addresses, '$client_type', '$event_type', $rx_phy_rate, $tx_phy_rate, $port, $network_id, $channel_width, $vlan_id, $aaa_server, $aaa_port, $aaa_username, $aaa_replymsg, $aaa_rtt, $aaa_attributes, $aaa_vlan_id)"""
        }
        .mkString(",")

      val updateUEDataQuery =
        s"""
          |with connected_ue as(select * from (values
          |    $onlineValues) as
          |    t(timestamp, last_status_at, ip_address_ts, org_id, venue_id, infra_id, device_serial, userdevice_status, vendor, band, channel, connected_time, rssi, ssid, mac, ipv4_addresses, ipv6_addresses, client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id, channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id)
          |),
          |current_connected_ue as (
          |	select cue.timestamp::timestamp without time zone, drcn.last_status_at as prev_last_status_at, cue.mac, drcn.mac as prev_mac, cue.device_serial, drcn.device_serial as prev_device_serial, cue.org_id, cue.venue_id, cue.infra_id, drcn.infra_id as prev_infra_id, cue.event_type,
          |	cue.client_type, drcn.client_type as prev_client_type, 'Minor' as impact, cue.userdevice_status, drcn.userdevice_status as prev_userdevice_status, cue.ssid, drcn.ssid as prev_ssid, case when cue.client_type = 'wireless' then null else cue.port end as port, drcn.port as prev_port, cue.vlan_id, drcn.vlan_id as prev_vlan_id, cue.channel, drcn.channel as prev_channel, cue.band, drcn.band as prev_band, cue.rssi, drcn.rssi as prev_rssi, cue.network_id, drcn.network_id as prev_network_id,
          |  cue.aaa_server, drcn.aaa_server as prev_aaa_server, cue.aaa_port, drcn.aaa_port as prev_aaa_port, cue.aaa_username, drcn.aaa_username as prev_aaa_username, cue.aaa_replymsg, drcn.aaa_replymsg as prev_aaa_replymsg, cue.aaa_rtt, drcn.aaa_rtt as prev_aaa_rtt,
          |  cue.aaa_attributes, cue.aaa_vlan_id
          |	from connected_ue cue left join device_realtime_clients_new drcn on (cue.mac = drcn.mac and cue.org_id = drcn.org_id)
          |),
          |wired_disconnect_port as (
          |	select timestamp, mac, org_id, venue_id, infra_id, device_serial, 'disconnected' as userdevice_status, 'client.leave.pipeline' as event_type, client_type, 'Minor' as impact, prev_port as port
          |	from current_connected_ue
          |	where prev_mac is not null and timestamp > prev_last_status_at and prev_userdevice_status = 'connected' and (device_serial != prev_device_serial or port != prev_port) and client_type = 'wired' and prev_client_type = 'wired'
          |),
          |insert_wired_port as (
          |	insert into $events_table
          |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, port)
          |	select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, port::text
          |	from wired_disconnect_port
          |	returning *
          |),
          |connect_event as (
          |	select timestamp, mac, device_serial, org_id, venue_id, infra_id, event_type, impact, userdevice_status,
          |    ssid, port, vlan_id, channel, band, rssi, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id
          |	from current_connected_ue where
          |  prev_mac is null
          |	or ((prev_userdevice_status = 'disconnected'
          |	or (client_type = 'wired' and (prev_device_serial != device_serial or port != prev_port)))
          | and timestamp > prev_last_status_at)
          |),
          |roam_event as (
          |	select timestamp, mac, device_serial, org_id, venue_id, infra_id, userdevice_status, 'client.roaming.pipeline' as event_type, impact, ssid, channel, band, rssi, vlan_id,
          |		json_build_object(
          |      'source', 'batch',
          |		'old_infra_id', prev_infra_id,
          |		'new_infra_id', infra_id,
          |		'old_band', prev_band,
          |		'new_band', band,
          |		'old_channel', prev_channel,
          |		'new_channel', channel,
          |		'old_signal', prev_rssi,
          |		'new_signal', rssi,
          |    'old_ssid', prev_ssid,
          |    'new_ssid', ssid,
          |    'old_vlan_id', prev_vlan_id,
          |    'new_vlan_id', vlan_id,
          |    'old_aaa_server', prev_aaa_server,
          |    'new_aaa_server', aaa_server,
          |    'old_aaa_port', prev_aaa_port,
          |    'new_aaa_port', aaa_port,
          |    'old_aaa_username', prev_aaa_username,
          |    'new_aaa_username', aaa_username,
          |    'old_aaa_replymsg', prev_aaa_replymsg,
          |    'new_aaa_replymsg', aaa_replymsg,
          |    'old_aaa_rtt', prev_aaa_rtt,
          |    'new_aaa_rtt', aaa_rtt
          |	)::text as payload
          |	from current_connected_ue
          |  where prev_mac is not null and timestamp > prev_last_status_at and prev_userdevice_status = 'connected' and (device_serial != prev_device_serial or band != prev_band or ssid != prev_ssid) and client_type = 'wireless' and prev_client_type = 'wireless'
          |),
          |insert_connect_event as (
          |	insert into $events_table
          |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, ssid, port, vlan, channel, band, rssi, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id)
          |	select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, ssid::text, port::text,
          |	case when vlan_id is null then null else ARRAY[vlan_id]::text[] end as vlan, channel::text, band::text, rssi::int, aaa_server::text, aaa_port::int, aaa_username::text, aaa_replymsg::text, aaa_rtt::int, aaa_attributes::jsonb, aaa_vlan_id::int
          |	from connect_event
          |	returning *
          |),
          |insert_roam_event as(
          | 	insert into $events_table
          |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, ssid, vlan, channel, band, rssi, payload)
          | select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, ssid::text,
          | case when vlan_id is null then null else ARRAY[vlan_id]::text[] end as vlan, channel::text, band::text, rssi::int, payload::text
          | from roam_event
          | )
          |insert into $table
          |(timestamp, last_status_at, ip_address_ts, org_id, venue_id, infra_id, device_serial, userdevice_status, vendor, band, channel, connected_time, rssi, ssid, mac, ipv4_addresses, ipv6_addresses, client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id, channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id)
          |select timestamp::timestamp without time zone, last_status_at::timestamp without time zone, ip_address_ts::timestamp without time zone, org_id, venue_id, infra_id, device_serial, userdevice_status, vendor, band, channel, connected_time::bigint, rssi, ssid, mac, ipv4_addresses, ipv6_addresses, client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id, channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes::jsonb, aaa_vlan_id::integer
          |from connected_ue
          |on conflict(mac, org_id)
          |do update set
          |timestamp = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.timestamp else $table.timestamp end,
          |last_status_at = case when EXCLUDED.timestamp > $table.last_status_at and ($table.userdevice_status != 'connected' or EXCLUDED.device_serial != $table.device_serial or EXCLUDED.band != $table.band or EXCLUDED.network_id != $table.network_id) then EXCLUDED.last_status_at else $table.last_status_at end,
          |org_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.org_id else $table.org_id end,
          |venue_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.venue_id else $table.venue_id end,
          |infra_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.infra_id else $table.infra_id end,
          |device_serial = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.device_serial else $table.device_serial end,
          |userdevice_status = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.userdevice_status else $table.userdevice_status end,
          |band = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.band end else $table.band end,
          |channel = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.channel end else $table.channel end,
          |connected_time = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.connected_time else $table.connected_time end,
          |rssi = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.rssi end else $table.rssi end,
          |vendor = EXCLUDED.vendor,
          |ssid = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.ssid end else $table.ssid end,
          |ipv4_addresses = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or EXCLUDED.ipv4_addresses[1] != $table.ipv4_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv4_addresses,1) > 0 then EXCLUDED.ipv4_addresses else $table.ipv4_addresses end,
          |ipv6_addresses = case when ($table.ipv6_addresses is null or $table.ipv6_addresses = '{}' or EXCLUDED.ipv6_addresses[1] != $table.ipv6_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv6_addresses,1) > 0 then EXCLUDED.ipv6_addresses else $table.ipv6_addresses end,
          |ip_address_ts = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or EXCLUDED.ipv4_addresses[1] != $table.ipv4_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv4_addresses,1) > 0 then EXCLUDED.ip_address_ts else $table.ip_address_ts end,
          |client_type = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.client_type else $table.client_type end,
          |event_type = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.event_type else $table.event_type end,
          |rx_phy_rate = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.rx_phy_rate end else $table.rx_phy_rate end,
          |tx_phy_rate = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.tx_phy_rate end else $table.tx_phy_rate end,
          |port = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.port else $table.port end,
          |network_id = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.network_id end else $table.network_id end,
          |switches = case when EXCLUDED.timestamp > $table.last_status_at and $table.userdevice_status = 'disconnected' then null else $table.switches end,
          |channel_width = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.channel_width end else $table.channel_width end,
          |vlan_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.vlan_id else $table.vlan_id end,
          |aaa_server = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_server else $table.aaa_server end,
          |aaa_port = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_port else $table.aaa_port end,
          |aaa_username = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_username else $table.aaa_username end,
          |aaa_replymsg = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_replymsg else $table.aaa_replymsg end,
          |aaa_rtt = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_rtt else $table.aaa_rtt end,
          |aaa_attributes = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_attributes else $table.aaa_attributes end,
          |aaa_vlan_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_vlan_id else $table.aaa_vlan_id end
          |""".stripMargin

      log.logDebug("Running updateOnlineClient UPSERT query")
      log.trace("Query: {}", updateUEDataQuery)
      val queryResult = dbPoolObject.storeDataToDatabasePool(updateUEDataQuery)
      log.logDebug("Database result: {}", queryResult)
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "AP Clients Online Upsert UDF time: {}ms",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        {
          log.logError("updateOnlineClient failed: error={}", e.getMessage, e)
        }
        ""
    }
  }

  def updateOfflineClient(df: DataFrame): String = {
    try {
      if (df.isEmpty) {
        return ""
      }
      log.logDebug(
        "Processing offline clients: count={}",
        df.count().asInstanceOf[AnyRef]
      )

      sendToKafkaOfflineClientAP(df)

      val before = System.currentTimeMillis
      log.logDebug("Updating offline clients in database")
      val table = "device_realtime_clients_new"
      val events_table = "userdevice_events"

      val offlineValues = df
        .collect()
        .map { row =>
          val timestamp = row.getAs[java.sql.Timestamp]("timestamp")
          val last_status_at = row.getAs[java.sql.Timestamp]("timestamp")
          val org_id = row.getAs[Int]("org_id")
          val venue_id = row.getAs[Int]("venue_id")
          val infra_id = row.getAs[Int]("infra_id")
          val device_serial = row.getAs[String]("device_serial")
          val mac = row.getAs[String]("mac")
          val userdevice_status = "disconnected"
          val event_type = "client.leave.pipeline"
          val client_type = row.getAs[String]("client_type")
          val port = Option(row.getAs[String]("port"))
            .map("'" + _ + "'")
            .getOrElse("NULL")
          val ssid = Option(row.getAs[String]("ssid"))
            .map("'" + _ + "'")
            .getOrElse("NULL")
          val band = Option(row.getAs[String]("band"))
            .map("'" + _ + "'")
            .getOrElse("NULL")
          val channel = Option(row.getAs[String]("channel"))
            .map("'" + _ + "'")
            .getOrElse("NULL")

          s"""('$timestamp', '$last_status_at', '$mac', $org_id, $venue_id, $infra_id, '$device_serial', '$userdevice_status', '$event_type', '$client_type', $port, $ssid, $band, $channel)"""
        }
        .mkString(",")

      val markDisconnectedUEQuery =
        s"""
          |with disconnected_ue as(select * from (values
          |    $offlineValues) as
          |    t(timestamp, last_status_at, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, client_type, port, ssid, band, channel)),
          |insert_into_events as (
          |	insert into $events_table
          |	(timestamp, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, impact, port, ssid, band, channel)
          |	select  timestamp::timestamp without time zone, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, 'Minor' as impact, port,  ssid, band, channel
          |	from disconnected_ue
          |	returning *
          |)
          |insert into $table
          |(timestamp, last_status_at, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, client_type)
          |select timestamp::timestamp without time zone,last_status_at::timestamp without time zone, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, client_type
          |from disconnected_ue
          |on conflict(mac, org_id)
          |do update set
          |timestamp = EXCLUDED.timestamp,
          |last_status_at = EXCLUDED.last_status_at,
          |userdevice_status = EXCLUDED.userdevice_status,
          |event_type = EXCLUDED.event_type
          |""".stripMargin

      log.logDebug("Executing offline client UPSERT")
      log.trace("Offline UPSERT query: {}", markDisconnectedUEQuery)
      val disconnectResult =
        dbPoolObject.storeDataToDatabasePool(markDisconnectedUEQuery)
      log.logDebug(
        "Offline UPSERT result: success={}",
        disconnectResult.asInstanceOf[AnyRef]
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "AP Clients Offline UPSERT completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )

      ""
    } catch {
      case e: Exception =>
        log.logError("updateOfflineClient failed: error={}", e.getMessage, e)
        ""
    }
  }

  def insertRoamingEvent(df: DataFrame): String = {
    try {
      val before = System.currentTimeMillis
      val events_table = "userdevice_events"
      log.logDebug(
        "Inserting roaming client events: count={}",
        df.count().asInstanceOf[AnyRef]
      )
      val roamingValues = df
        .collect()
        .map { row =>
          val timestamp = LocalDateTime.now(ZoneOffset.UTC)
          val old_infra_id =
            Option(row.getAs[Int]("old_infra_id")).getOrElse(null)
          val new_infra_id =
            Option(row.getAs[Int]("new_infra_id")).getOrElse(null)
          val mac =
            Option(row.getAs[String]("mac")).map("'" + _ + "'").getOrElse(null)
          val old_band = Option(row.getAs[String]("old_band")).getOrElse(null)
          val new_band = Option(row.getAs[String]("new_band")).getOrElse(null)
          val old_channel =
            Option(row.getAs[String]("old_channel")).getOrElse(null)
          val new_channel =
            Option(row.getAs[String]("new_channel")).getOrElse(null)
          val old_signal = Option(row.getAs[Int]("old_signal")).getOrElse(null)
          val new_signal = Option(row.getAs[Int]("new_signal")).getOrElse(null)
          val org_id = Option(row.getAs[Int]("org_id")).getOrElse(null)
          val venue_id = Option(row.getAs[Int]("venue_id")).getOrElse(null)
          val device_serial = Option(row.getAs[String]("device_serial"))
            .map("'" + _ + "'")
            .getOrElse(null)
          val impact = s"'Minor'"
          val event_type = s"'client.roaming.pipeline'"
          val userdevice_status = s"'connected'"
          val payload =
            s"""'{"old_infra_id":$old_infra_id, "new_infra_id":$new_infra_id, "old_band":"$old_band", "new_band":"$new_band", "old_channel":$old_channel, "new_channel":$new_channel, "old_signal":$old_signal, "new_signal":$new_signal}'"""

          s"""($payload, '$timestamp', $mac, $org_id, $venue_id, $new_infra_id, $device_serial, $impact, $event_type, $userdevice_status)"""
        }
        .mkString(",")

      val roamingEventQuery =
        s"""
          |insert into $events_table (payload, timestamp, mac, org_id, venue_id, infra_id, device_serial, impact, event_type, userdevice_status)
          |values $roamingValues
          |""".stripMargin

      log.trace("Roaming event INSERT query: {}", roamingEventQuery)
      val roamingResult =
        dbPoolObject.storeDataToDatabasePool(roamingEventQuery)
      log.logDebug(
        "Roaming event INSERT result: success={}",
        roamingResult.asInstanceOf[AnyRef]
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "Insert roaming events completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        log.logError("insertRoamingEvent failed: error={}", e.getMessage, e)
        ""
    }
  }

  def sendToKafkaOnlineClientAP(onlineDF: DataFrame): String = {
    try {
      val before = System.currentTimeMillis
      val kafkaTopic = "cloud_ue_event_queue"
      val jsonDF = onlineDF
        .groupBy("org_id")
        .agg(
          collect_list(
            struct(
              "mac",
              "timestamp",
              "org_id",
              "venue_id",
              "infra_id",
              "device_serial",
              "band",
              "rx_phy_rate",
              "tx_phy_rate",
              "channel",
              "connected",
              "rssi",
              "vendor",
              "ssid",
              "ipv4_addresses",
              "ipv6_addresses",
              "client_type",
              "network_id",
              "infra_name",
              "port",
              "vlan_id",
              "client_name"
            )
          ).as("values")
        )

      val jsonString = jsonDF.toJSON.collect().mkString(", ")

      val result =
        s"""{"type":"client.join.pipeline","payload":[$jsonString]}"""
      log.trace("Online client AP Kafka payload: {}", result)

      sendToKafka(result, kafkaTopic)
      log.logDebug(
        "Online client AP join event sent to Kafka: topic={}",
        kafkaTopic
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "AP Clients Online Kafka completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        log.logError(
          "sendToKafkaOnlineClientAP failed: error={}",
          e.getMessage,
          e
        )
        ""
    }
  }

  def sendToKafkaOfflineClientAP(offlineDF: DataFrame): String = {
    try {
      val before = System.currentTimeMillis
      val kafkaTopic = "cloud_ue_event_queue"
      val jsonDF = offlineDF
        .groupBy("org_id")
        .agg(
          collect_list(
            struct(
              "mac",
              "timestamp",
              "org_id",
              "venue_id",
              "infra_id",
              "device_serial",
              "client_type",
              "vlan",
              "port"
            )
          ).as("values")
        )

      //      println("============", jsonDF)

      val jsonString = jsonDF.toJSON.collect().mkString(", ")
      //      println("============", jsonString)

      val result =
        s"""{"type":"client.leave.pipeline","payload":[$jsonString]}"""
      log.trace("Offline client AP Kafka payload: {}", result)

      sendToKafka(result, kafkaTopic)
      log.logDebug(
        "Offline client AP leave event sent to Kafka: topic={}",
        kafkaTopic
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "AP Clients Offline Kafka completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        log.logError(
          "sendToKafkaOfflineClientAP failed: error={}",
          e.getMessage,
          e
        )
        ""
    }
  }
}


object Transformation {
  def apply(container: Container) = new TransformationImpl(container)

}
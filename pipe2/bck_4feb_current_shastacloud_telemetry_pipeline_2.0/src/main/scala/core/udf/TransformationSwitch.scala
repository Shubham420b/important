package shasta.telemetry.datapipeline
package core.udf

import org.slf4j.Logger
import scala.collection.mutable
import org.apache.spark.sql.DataFrame

import di.Container
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import infrastructure.config.EnvConfig
import infrastructure.repositories.database.DriverJdbcPool

class UEobj(
    infra_id: String,
    venue_id: String,
    org_id: String,
    mac: String,
    device_serial: String
) {}

trait TransformationSwitch {
  def upsertSwitchUEConnected(df: DataFrame): String
  def upsertSwitchUEConnectedtoRealTimeTable(uniqueSerial: DataFrame): String
  def updateSwitchUEDisconnectedtoRealTimeTable(): String
  def createSwitchUEEvent(df: DataFrame, uniqueSerial: DataFrame): String
  def getActiveSwitchUE(df: DataFrame, dfactiveue: DataFrame): String
}

final class TransformationSwitchImpl(container: Container) extends TransformationSwitch {
  val log: Logger = container.log.forName("[ClientsUdfSwitch]")
  val envConfig: EnvConfig = container.envConfig
  val dbPoolObject = new DriverJdbcPool(container.config)
  private val switchHelperTable = "device_switch_clients"
  private val clientsTable = "device_realtime_clients_new"
  private val clientEventsTable = "userdevice_events"

  def upsertSwitchUEConnected(df: DataFrame): String = {
    val before = System.currentTimeMillis

    log.logDebug(
      "upsertSwitchUEConnected started: count={}",
      df.count().asInstanceOf[AnyRef]
    )
    try {

      val onlineSwitchValues = df
        .collect()
        .map { row =>
          val timestamp = row.getAs[String]("timestamp")
          val org_id = row.getAs[Int]("org_id")
          val venue_id = row.getAs[Int]("venue_id")
          val infra_id = row.getAs[Int]("infra_id")
          val device_serial = row.getAs[String]("device_serial")
          val userdevice_status = "connected"
          val vendor = row.getAs[String]("vendor") match {
            case null  => "NULL"
            case value => s"'${value.replaceAll("'", "''")}'"
          }
          val mac = row.getAs[String]("mac")
          val port = row.getAs[String]("port")

          val vlan = row.getAs[Seq[String]]("vlan") match {
            case null => "null"
            case value =>
              val vlan: String = s"'{${value.mkString(", ")}}'"
              vlan
          }

          s"""('$timestamp', $org_id, $venue_id, $infra_id,'$device_serial', '$userdevice_status', '$mac', $vendor, '$port', $vlan)"""
        }
        .mkString(",")

      val updateSwitchUEDataQuery =
        s"""
          |insert into $switchHelperTable (timestamp, org_id, venue_id, infra_id, device_serial, userdevice_status, mac, vendor, port, vlan)
          |values
          |$onlineSwitchValues
          |on conflict (mac,device_serial)
          |do update set
          |timestamp = case when $switchHelperTable.userdevice_status = 'connected' then $switchHelperTable.timestamp else EXCLUDED.timestamp end,
          |org_id = EXCLUDED.org_id,
          |venue_id = EXCLUDED.venue_id,
          |infra_id = EXCLUDED.infra_id,
          |userdevice_status = EXCLUDED.userdevice_status,
          |port = EXCLUDED.port,
          |vlan = EXCLUDED.vlan
          |""".stripMargin

      log.trace("upsertSwitchUEConnected query: {}", updateSwitchUEDataQuery)
      val queryResult =
        dbPoolObject.storeDataToDatabasePool(updateSwitchUEDataQuery)

      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "upsertSwitchUEConnected completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        val totalTime = System.currentTimeMillis - before
        log.logError(
          "upsertSwitchUEConnected failed: durationMs={}, error={}",
          totalTime.asInstanceOf[AnyRef],
          e.getMessage,
          e
        )
        ""
    }
  }

  def upsertSwitchUEConnectedtoRealTimeTable(uniqueSerial: DataFrame): String = {
    val before = System.currentTimeMillis
    log.logDebug(
      "upsertSwitchUEConnectedtoRealTimeTable started: count={}",
      uniqueSerial.count().asInstanceOf[AnyRef]
    )
    try {
      val serialQuery = uniqueSerial
        .collect()
        .map { row =>
          val device_serial = row.getAs[String]("device_serial")

          s"""'$device_serial'"""
        }
        .mkString(",")

      val upsertSwitchUEConnectedtoRealTimeTableQuery =
        s"""
          |with macs as (
          |select distinct(mac) from $switchHelperTable where device_serial in ($serialQuery)),
          |connected_ue as(
          |select
          |	min(timestamp) as timestamp,
          |	min(vendor) as vendor,
          |	mac,
          |jsonb_agg(
          |    json_build_object(
          |		'infra_id',infra_id,
          |		'mac_address',device_serial,
          |        'port', port,
          |		'vlan', vlan,
          |        'last_connected',timestamp
          |        )) as switches
          |	from $switchHelperTable where userdevice_status = 'connected' and mac in (select mac from macs)
          |	group by mac,org_id
          |), connected_ue_with_meta_data as(
          |select connected_ue.*, mac_address as device_serial, org_id,venue_id,-1 as infra_id from connected_ue
          |	left join "Infrastructure" infra
          |	on((switches->0->>'infra_id')::integer = infra.infra_item_id)
          |
          |)
          |insert into $clientsTable
          |(timestamp,last_status_at,org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,client_type,switches, first_connected_at)
          |select timestamp,timestamp,org_id,venue_id,infra_id,device_serial, 'connected' as userdevice_status,mac, vendor,'client.join.pipeline' as event_type,'wired' as client_type,switches, timestamp
          |from connected_ue_with_meta_data
          |ON CONFLICT (mac,org_id)
          |do update
          |set timestamp = now()::timestamp,
          |	last_status_at = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.last_status_at else $clientsTable.last_status_at end,
          |
          |
          |    org_id = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.org_id else $clientsTable.org_id end,
          |		venue_id = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.venue_id else $clientsTable.venue_id end,
          |		infra_id = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.infra_id else $clientsTable.infra_id end,
          |		device_serial = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.device_serial else $clientsTable.device_serial end,
          |		event_type = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.event_type else $clientsTable.event_type end,
          |		client_type = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then EXCLUDED.client_type else $clientsTable.client_type end,
          |		userdevice_status = case when ($clientsTable.client_type = 'wired' and (
          |        			($clientsTable.infra_id = -1 or ($clientsTable.infra_id != -1 and $clientsTable.userdevice_status = 'disconnected'))))
          |						then 'connected' else $clientsTable.userdevice_status end,
          |
          |        switches = EXCLUDED.switches,
          |        first_connected_at = COALESCE($clientsTable.first_connected_at, EXCLUDED.first_connected_at)
          |
          |""".stripMargin

      log.trace(
        "upsertSwitchUEConnectedtoRealTimeTable query: {}",
        upsertSwitchUEConnectedtoRealTimeTableQuery
      )

      val queryResult = dbPoolObject.storeDataToDatabasePool(
        upsertSwitchUEConnectedtoRealTimeTableQuery
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "upsertSwitchUEConnectedtoRealTimeTable completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )

      ""
    } catch {
      case e: Exception =>
        val totalTime = System.currentTimeMillis - before
        log.logError(
          "upsertSwitchUEConnectedtoRealTimeTable failed: durationMs={}, error={}",
          totalTime.asInstanceOf[AnyRef],
          e.getMessage,
          e
        )
        ""
    }
  }

  def updateSwitchUEDisconnectedtoRealTimeTable(): String = {

    val before = System.currentTimeMillis
    log.logDebug("updateSwitchUEDisconnectedtoRealTimeTable started")
    try {

      val upsertSwitchUEDisconnectedtoRealTimeTableQuery =
        s"""
          |with disconnected_ue as(
          |select mac from $switchHelperTable where userdevice_status = 'disconnected'
          |group by mac),
          |isolate_disconnected_ue as(
          |select disconnected_ue.mac from disconnected_ue
          |	left join $switchHelperTable dsc
          |	on (disconnected_ue.mac = dsc.mac and dsc.userdevice_status = 'connected')
          |    where dsc.userdevice_status is null
          |)
          |update $clientsTable
          |set userdevice_status = case when $clientsTable.infra_id = -1 then 'disconnected' else $clientsTable.userdevice_status end,
          |	event_type = case when $clientsTable.infra_id = -1 then 'client.leave.pipeline' else $clientsTable.event_type end,
          |	band = case when $clientsTable.infra_id = -1 then null else $clientsTable.band end,
          |	channel = case when $clientsTable.infra_id = -1 then null else $clientsTable.channel end,
          |	ssid = case when $clientsTable.infra_id = -1 then null else $clientsTable.ssid end,
          |	rssi = case when $clientsTable.infra_id = -1 then null else $clientsTable.rssi end,
          |	ipv4_addresses = case when $clientsTable.infra_id = -1 then null else $clientsTable.ipv4_addresses end,
          |	ipv6_addresses = case when $clientsTable.infra_id = -1 then null else $clientsTable.ipv6_addresses end,
          |	port = case when $clientsTable.infra_id = -1 then null else $clientsTable.port end,
          |	vlan_id = case when $clientsTable.infra_id = -1 then null else $clientsTable.vlan_id end,
          |	network_id = case when $clientsTable.infra_id = -1 then null else $clientsTable.network_id end,
          |	connected_time = case when $clientsTable.infra_id = -1 then null else $clientsTable.connected_time end,
          |	switches = null
          |where mac in (select * from isolate_disconnected_ue)
          |
          |""".stripMargin

      log.trace(
        "updateSwitchUEDisconnectedtoRealTimeTable query: {}",
        upsertSwitchUEDisconnectedtoRealTimeTableQuery
      )
      val queryResult = dbPoolObject.storeDataToDatabasePool(
        upsertSwitchUEDisconnectedtoRealTimeTableQuery
      )
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "updateSwitchUEDisconnectedtoRealTimeTable completed: durationMs={}",
        totalTime.asInstanceOf[AnyRef]
      )

      ""
    } catch {
      case e: Exception =>
        val totalTime = System.currentTimeMillis - before
        log.logError(
          "updateSwitchUEDisconnectedtoRealTimeTable failed: durationMs={}, error={}",
          totalTime.asInstanceOf[AnyRef],
          e.getMessage,
          e
        )
        ""
    }
  }

  def createSwitchUEEvent(df: DataFrame, uniqueSerial: DataFrame): String = {

    val before = System.currentTimeMillis

    log.logDebug(
      "createSwitchUEEvent started: dfCount={}, uniqueSerialCount={}",
      df.count().asInstanceOf[AnyRef],
      uniqueSerial.count().asInstanceOf[AnyRef]
    )
    var result = mutable.MutableList[String]()

    try {

      // println("createSwitchUEEvent: End, TimeElapsed3: "+(System.currentTimeMillis-before))
      val serialQuery = uniqueSerial
        .collect()
        .map { row =>
          val device_serial = row.getAs[String]("device_serial")
          val timestamp = row.getAs[String]("timestamp")

          s"""('$timestamp'::timestamp,'$device_serial')"""
        }
        .mkString(",")
      var eventQuery = ""
      // println("createSwitchUEEvent: End, TimeElapsed2: "+(System.currentTimeMillis-before))

      if (!df.isEmpty) {

        val onlineSwitchValues = df
          .collect()
          .map { row =>
            val timestamp = row.getAs[String]("timestamp")
            val org_id = row.getAs[Int]("org_id")
            val venue_id = row.getAs[Int]("venue_id")
            val infra_id = row.getAs[Int]("infra_id")
            val device_serial = row.getAs[String]("device_serial")
            // val vendor = "null"
            val vendor = row.getAs[String]("vendor") match {
              case null  => "NULL"
              case value => s"'${value.replaceAll("'", "''")}'"
            }
            val mac = row.getAs[String]("mac")

            val port = row.getAs[String]("port")

            val vlan = row.getAs[Seq[String]]("vlan") match {
              case null => "null"
              case value =>
                val vlan: String = s"'{${value.mkString(", ")}}'::text[]"
                vlan
            }
            s"""('$timestamp'::timestamp, $org_id, $venue_id, $infra_id,'$device_serial', '$mac', $vendor,'$port',$vlan)"""
          }
          .mkString(",")
        // println("createSwitchUEEvent: End, TimeElapsed1: "+(System.currentTimeMillis-before))

        eventQuery = s"""
            |with connected_ue as(select * from (values
            |    $onlineSwitchValues) as
            |    t(timestamp, org_id, venue_id, infra_id, device_serial, mac, vendor, port, vlan)),
            |    received_device_serial as(select * from (values
            |    $serialQuery) as
            |    t(timestamp, device_serial)),
            |	db_connected_ue as (
            |    select org_id,venue_id,infra_id,$switchHelperTable.device_serial,mac,vendor,rds.timestamp,vlan,port
            |    from $switchHelperTable
            |				inner join received_device_serial rds
            |				on ($switchHelperTable.device_serial = rds.device_serial and userdevice_status = 'connected')
            |
            | ),
            |    ue_events as (
            |	    select
            |		(case when acu.mac is null then db_connected_ue.org_id else acu.org_id end) as org_id,
            |		(case when acu.mac is null then db_connected_ue.venue_id else acu.venue_id end) as venue_id,
            |		(case when acu.mac is null then db_connected_ue.infra_id else acu.infra_id end) as infra_id,
            |		(case when acu.mac is null then db_connected_ue.device_serial else acu.device_serial end) as device_serial,
            |		(case when acu.mac is null then db_connected_ue.mac else acu.mac end) as mac,
            |		(case when acu.mac is null then db_connected_ue.vendor else acu.vendor end) as vendor,
            |		(case when acu.mac is null then db_connected_ue.timestamp else acu.timestamp end) as timestamp,
            |		(case when acu.mac is null then db_connected_ue.port else acu.port end) as port,
            |		(case when acu.mac is null then db_connected_ue.vlan else acu.vlan end) as vlan,
            |
            |        (case when acu.mac is null then 'disconnected' else 'connected' end) as userdevice_status,
            |		(case when acu.mac is null then 'client.leave.pipeline' else 'client.join.pipeline' end) as event_type,
            |		'Minor' as impact from db_connected_ue
            |		full outer join connected_ue acu
            |			on (db_connected_ue.mac = acu.mac and db_connected_ue.device_serial = acu.device_serial)
            |		     where (acu.mac is null and db_connected_ue.mac is not null) or (acu.mac is not null and db_connected_ue.mac is null)
            |        ),
            |		inserted_ue_event as (
            |			insert into $clientEventsTable
            |			(timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact,port,vlan)
            |			select ue_events.timestamp,
            |    ue_events.org_id,
            |    ue_events.venue_id,
            |    ue_events.infra_id,
            |    ue_events.device_serial,
            |    ue_events.userdevice_status,
            |    ue_events.mac,
            |    ue_events.vendor,
            |    ue_events.event_type,
            |    ue_events.impact,
            |	  ue_events.port,
            |	  ue_events.vlan
            |    from ue_events
            |    left join $clientsTable drcn
            |    on (ue_events.mac = drcn.mac and ue_events.org_id = drcn.org_id)
            |    where drcn.infra_id is null or drcn.infra_id = -1
            |		),
            |		update_disconnected_ue as (
            |		update $switchHelperTable dsc
            |			set userdevice_status = 'disconnected',
            |                timestamp = iue.timestamp
            |			from ue_events iue
            |			where dsc.mac = iue.mac and dsc.device_serial = iue.device_serial and iue.userdevice_status = 'disconnected'
            |			returning dsc.*
            |		),
            |        get_disconnected_unique as (
            |        select mac,org_id, count(*) as len
            |        from ue_events
            |        where userdevice_status = 'disconnected'
            |        group by mac, org_id
            |        ),
            |        update_disconnect_wireless_ue as (
            |update $clientsTable
            |set switches = case when $clientsTable.userdevice_status = 'connected' then null else $clientsTable.switches end
            |	from get_disconnected_unique rdcue
            |	where $clientsTable.mac = rdcue.mac and $clientsTable.org_id = rdcue.org_id and $clientsTable.switches is not null and jsonb_array_length($clientsTable.switches) = rdcue.len and $clientsTable.client_type = 'wireless'
            |),
            |update_disconnect_wired_ue as (
            |update $clientsTable drcnw
            |set switches = case when (drcnw.userdevice_status = 'connected' and drcnw.infra_id != -1 ) then null else drcnw.switches end,
            |	userdevice_status = case when drcnw.infra_id = -1 then 'disconnected' else drcnw.userdevice_status end,
            |	timestamp = now()::timestamp,
            |    last_status_at = case when drcnw.infra_id = -1 then now()::timestamp  else drcnw.last_status_at end,
            |	event_type = case when drcnw.infra_id = -1 then 'client.leave.pipeline'  else drcnw.event_type end
            |	from get_disconnected_unique rdcue
            |	where drcnw.mac = rdcue.mac and drcnw.org_id = rdcue.org_id and drcnw.switches is not null and jsonb_array_length(drcnw.switches) = rdcue.len and drcnw.client_type = 'wired'
            |)
            |
            |		select org_id, jsonb_agg(
            |    json_build_object(
            |		'infra_id',infra_id,
            |		'device_serial',device_serial,
            |		'mac',mac,
            |     'vendor',vendor,
            |        'venue_id', venue_id,
            |		'org_id', org_id,
            |    'vlan', vlan,
            |    'port', port
            |        )) as values from update_disconnected_ue
            |		group by org_id
            |
            |""".stripMargin

      } else {
        eventQuery = s"""
            |with received_device_serial as(select * from (values
            |	$serialQuery) as
            |    t(timestamp, device_serial)),
            | disconnected_ue_event as (
            |     select org_id,venue_id,infra_id,
            |	 $switchHelperTable.device_serial,
            |	 mac,vendor,now()::timestamp as timestamp,
            |   'disconnected' as userdevice_status,
            |   'client.leave.pipeline' as event_type,
            |   'Minor' as impact,
            |   vlan,
            |   port
            |    from $switchHelperTable
            |	 join received_device_serial rds
            |	 on ($switchHelperTable.device_serial = rds.device_serial and userdevice_status = 'connected')
            |    ),
            |
            |   inserted_ue_event as (
            |    insert into $clientEventsTable
            |    (timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact,port,vlan)
            |    select disconnected_ue_event.timestamp,
            |    disconnected_ue_event.org_id,
            |    disconnected_ue_event.venue_id,
            |    disconnected_ue_event.infra_id,
            |    disconnected_ue_event.device_serial,
            |    disconnected_ue_event.userdevice_status,
            |    disconnected_ue_event.mac,
            |    disconnected_ue_event.vendor,
            |    disconnected_ue_event.event_type,
            |    disconnected_ue_event.impact,
            |	disconnected_ue_event.port,
            |	disconnected_ue_event.vlan
            |    from disconnected_ue_event
            |    left join $clientsTable drcn
            |    on (disconnected_ue_event.mac = drcn.mac and disconnected_ue_event.org_id = drcn.org_id)
            |    where drcn.infra_id is null or drcn.infra_id = -1
            |),
            |
            |update_disconnected_ue as (
            |        update $switchHelperTable dsc
            |            set userdevice_status = 'disconnected',
            |                timestamp = iue.timestamp
            |            from disconnected_ue_event iue
            |            where dsc.mac = iue.mac and dsc.device_serial = iue.device_serial
            |            returning dsc.*
            |        ),
            |connected_ue as(
            |select
            |    min($switchHelperTable.timestamp) as timestamp,
            |    min($switchHelperTable.vendor) as vendor,
            |    $switchHelperTable.mac,
            |jsonb_agg(
            |    json_build_object(
            |        'infra_id',$switchHelperTable.infra_id,
            |        'mac_address',$switchHelperTable.device_serial,
            |        'port', $switchHelperTable.port,
            |        'vlan', $switchHelperTable.vlan,
            |	    'last_connected',$switchHelperTable.timestamp
            |        )) as switches
            |    from $switchHelperTable
            |	join update_disconnected_ue udcue
            |      on ($switchHelperTable.mac = udcue.mac and $switchHelperTable.userdevice_status = 'connected')
            |    where $switchHelperTable.device_serial not in (select device_serial from received_device_serial)
            |	group by $switchHelperTable.mac, $switchHelperTable.org_id
            |),
            |connected_ue_with_meta_data as(
            |select connected_ue.*, mac_address as device_serial, org_id,venue_id,-1 as infra_id from connected_ue
            |    left join "Infrastructure" infra
            |    on((switches->0->>'infra_id')::integer = infra.infra_item_id)
            |),
            |realtime_disconnect_ue as (
            |select udue.mac, udue.org_id from update_disconnected_ue udue
            |	  left join  connected_ue_with_meta_data cue
            |     on (cue.mac = udue.mac and cue.org_id = udue.org_id)
            |	where cue.mac is null
            |	group by udue.mac, udue.org_id
            |),
            |realtime_connect_ue as (
            |	 select * from connected_ue_with_meta_data
            |),
            |update_disconnect_wireless_ue as (
            |update $clientsTable
            |set switches = case when $clientsTable.userdevice_status = 'connected' then null else $clientsTable.switches end
            |	from realtime_disconnect_ue rdcue
            |	where $clientsTable.mac = rdcue.mac and $clientsTable.org_id = rdcue.org_id  and $clientsTable.client_type = 'wireless'
            |),
            |update_disconnect_wired_ue as (
            |update $clientsTable drcnw
            |set switches = case when (drcnw.userdevice_status = 'connected' and drcnw.infra_id != -1 ) then null else drcnw.switches end,
            |	userdevice_status = case when drcnw.infra_id = -1 then 'disconnected' else drcnw.userdevice_status end,
            |	timestamp = now()::timestamp,
            |	last_status_at = case when drcnw.infra_id = -1 then now()::timestamp  else drcnw.last_status_at end,
            |
            |    event_type = case when drcnw.infra_id = -1 then 'client.leave.pipeline'  else drcnw.event_type end
            |	from realtime_disconnect_ue rdcue
            |	where drcnw.mac = rdcue.mac and drcnw.org_id = rdcue.org_id and drcnw.client_type = 'wired'
            |),
            |update_json_only as (
            |update $clientsTable drcnj
            |	set switches = rcue.switches
            |	from realtime_connect_ue rcue
            |	where drcnj.mac = rcue.mac and drcnj.org_id = rcue.org_id and (drcnj.client_type = 'wireless' or (drcnj.infra_id != -1 and drcnj.userdevice_status = 'connected'))
            |),
            |update_isolate_connect_ue as (
            |	update $clientsTable drcn
            |set
            |    timestamp = now()::timestamp,
            |    last_status_at = rcue.timestamp,
            |    org_id = rcue.org_id,
            |    venue_id = rcue.venue_id,
            |    infra_id = rcue.infra_id,
            |    device_serial = rcue.device_serial,
            |    event_type = 'client.join.pipeline',
            |	switches = rcue.switches,
            |    userdevice_status = 'connected'
            |from realtime_connect_ue rcue
            |where drcn.mac = rcue.mac and drcn.org_id = rcue.org_id and drcn.client_type = 'wired' and (drcn.infra_id = -1 or drcn.userdevice_status = 'disconnected')
            |)
            |select org_id, jsonb_agg(
            |    json_build_object(
            |		'infra_id',infra_id,
            |		'device_serial',device_serial,
            |		'mac',mac,
            |        'venue_id', venue_id,
            |		'org_id', org_id,
            |    'vlan', vlan,
            |    'port', port
            |        )) as values from update_disconnected_ue
            |	group by org_id
            |
            |""".stripMargin
      }

      log.trace("createSwitchUEEvent query: {}", eventQuery)

      result =
        dbPoolObject.getDataFromDatabasePoolwithPredefinedModel(eventQuery)

      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "createSwitchUEEvent completed: durationMs={}, resultCount={}",
        totalTime.asInstanceOf[AnyRef],
        result.size.asInstanceOf[AnyRef]
      )
      result.mkString(",")
    } catch {
      case e: Exception =>
        val totalTime = System.currentTimeMillis - before
        log.logError(
          "createSwitchUEEvent failed: durationMs={}, error={}",
          totalTime.asInstanceOf[AnyRef],
          e.getMessage,
          e
        )
        ""
    }
  }

  def getActiveSwitchUE(df: DataFrame, dfactiveue: DataFrame): String = {

    val before = System.currentTimeMillis
    log.logDebug(
      "getActiveSwitchUE started: dfCount={}, dfactiveueCount={}",
      df.count().asInstanceOf[AnyRef],
      dfactiveue.count().asInstanceOf[AnyRef]
    )
    var result = mutable.MutableList[String]()

    try {

      val macList = df
        .collect()
        .map { row =>
          val mac = row.getAs[String]("mac")

          s"""'$mac'"""
        }
        .mkString(",")
      val macWithSerial = dfactiveue
        .collect()
        .map { row =>
          val device_serial = row.getAs[String]("device_serial")
          val mac = row.getAs[String]("mac")

          val timestamp = row.getAs[String]("timestamp")

          s"""('$timestamp'::timestamp,'$device_serial','$mac')"""
        }
        .mkString(",")
      var eventQuery =
        s"""
          |with received_ue as(select * from (values
          |    $macWithSerial) as
          |    t(timestamp, device_serial,mac)),
          |    active_macs as (
          |select mac, org_id from $clientsTable
          |	where userdevice_status = 'connected' and infra_id = -1 and mac in ($macList)
          |),
          |active_switch_ue as (
          |	select $switchHelperTable.* from $switchHelperTable
          | join active_macs amacs
          | on ($switchHelperTable.mac = amacs.mac and $switchHelperTable.org_id = amacs.org_id and $switchHelperTable.userdevice_status = 'connected')
          | join received_ue rue
          | on ($switchHelperTable.mac = rue.mac and $switchHelperTable.device_serial = rue.device_serial and $switchHelperTable.timestamp = rue.timestamp)
          |),
          |with_meta_data as (
          |	select active_switch_ue.*,infra_display_name as infra_name,client_name from active_switch_ue
          | join "Infrastructure" infra
          | on (active_switch_ue.infra_id = infra.infra_item_id)
          |  left join userdevice_lookup udl
          |	on (active_switch_ue.mac = udl.mac)
          |
          |)
          |select org_id,
          | jsonb_agg(
          |    json_build_object(
          |		'infra_id',infra_id,
          |		'device_serial',device_serial,
          |		'mac',mac,
          |     'venue_id', venue_id,
          |     'port', port,
          |     'vendor',vendor,
          |     'vlan', vlan,
          |		'org_id', org_id,
          |		'last_status_at',timestamp,
          |		'client_type', 'wired',
          |		'infra_name',infra_name,
          |		'client_name',client_name
          |        )) as values
          |from with_meta_data
          | group by org_id
          |
          |
          |
          |""".stripMargin

      log.trace("getActiveSwitchUE query: {}", eventQuery)
      result =
        dbPoolObject.getDataFromDatabasePoolwithPredefinedModel(eventQuery)

      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "getActiveSwitchUE completed: durationMs={}, resultCount={}",
        totalTime.asInstanceOf[AnyRef],
        result.size.asInstanceOf[AnyRef]
      )
      result.mkString(",")
    } catch {
      case e: Exception =>
        val totalTime = System.currentTimeMillis - before
        log.logError(
          "getActiveSwitchUE failed: durationMs={}, error={}",
          totalTime.asInstanceOf[AnyRef],
          e.getMessage,
          e
        )
        ""
    }
  }

}

object TransformationSwitch {
  def apply(container: Container) = new TransformationSwitchImpl(container)
}
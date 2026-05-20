import {BindingScope, inject, injectable} from '@loopback/core';
import {repository} from '@loopback/repository';
import {AuthenticationBindings} from '@loopback/authentication';
import {BaseLogger} from '../logging';
import {OrganizationRepository} from '../repositories';
import {TmDbDataSource} from '../datasources';
import {ErrorMessage, ErrorCode, Util} from '../global';

export interface TelDataParams {
  macAddress: string;
  interval?: number;
  orgId: number;
  columns?: string;
}

export interface TelDataResponse {
  linkState?: any;
  lldpPeers?: any;
  publicIP?: string;
  portsData?: any[];
}

@injectable({scope: BindingScope.REQUEST})
export class TelDataService extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @inject('datasources.tm_db') private tmDataSource: TmDbDataSource,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext,
  ) {
    super({
      method: currentUser?.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser?.url,
      os: currentUser?.os,
      browser: currentUser?.browser,
    });
  }

  async getTelData(params: TelDataParams): Promise<TelDataResponse> {
    try {
      const {macAddress, interval, orgId, columns = ''} = params;

      this.info(`infraPortStatistics: macAddress: ${macAddress}, interval: ${interval}, orgId: ${orgId}, columns: ${columns}`);
      const telPerfStart = Date.now();
      const telPerf = (label: string) => this.info(`[TEL-PERF] ${label}: +${Date.now() - telPerfStart}ms`);
      
      const normalizedColumns = columns ? columns.toLowerCase().trim().replace(/\s+/g, '') : '';
      let columnsArr = normalizedColumns.split(',');
      const graphInterval = interval ?? 30;
      const processInterval = interval ?? 0; // For realtime interval is 0

      // Validate Mac Address
      const macRegex = new RegExp("[0-9a-fA-F]{12}");
      if (!macRegex.test(macAddress) || macAddress.length !== 12) {
        this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_MAC_ADDRESS,
          ErrorCode.INVALID_MAC_ADDRESS
        );
      }

      // Validate Infrastructure Details - Use direct SQL query to match original logic
      const infraQuery = `
        SELECT
          infra_item_id as "infraItemId",
          infra_type_id as "infraTypeId",
          mac_address as "macAddress",
          org_id as "orgId",
          venue_id as "venueId",
          infra_category as "infraCategory",
          public_ip as "publicIP",
          status
        FROM "Infrastructure"
        WHERE "mac_address" = $1
          AND "is_active" = true
          AND "enabled" = true
          AND "org_id" = $2
      `;

      const infraResult = await this.tmDataSource.execute(infraQuery, [macAddress, orgId]);
      const infra = infraResult && infraResult.length > 0 ? infraResult[0] : null;
      telPerf('T1. infra validation query (tmDB)');

      if (infra == null) {
        this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND,
        );
      }

      let response: TelDataResponse = {};
      
      // Get infrastructure real-time stats from telemetry database
      const infraStatsQuery = `select * from "infra_stats_realtime" where device_serial = '${macAddress}' and venue_id = ${infra?.venueId} and org_id = ${infra?.orgId}`;
      const infraStats = await this.tmDataSource.execute(infraStatsQuery);
      telPerf('T2. infra_stats_realtime query (tmDB)');

      if (infraStats && infraStats[0]) {
        response.linkState = infraStats[0]?.link_state_json || {};
        response.lldpPeers = infraStats[0]?.modified_lldp_peers_json || {};
        response.publicIP = infra?.publicIP;
      }

      let isAp = false;

      if (infra?.infraCategory == 1) {
        isAp = true;
        columnsArr = columnsArr.filter((col: string) => col !== 'PoE');
      }

      // Process dates for switch port statistics
      const dates = Util.processDatePortStatisticsTrend(processInterval);
      const startDate = dates.startDate;
      const endDate = dates.endDate;
      const intervalInSeconds = processInterval * 60;
      
      let table = 'switch_port_stats_history';
      if (isAp) {
        table = 'ap_port_stats_history';
      }

      let columnsSet: Set<string> = new Set([`${table}.port`]);
      if (!isAp) {
        columnsSet.add(`l.is_uplink_port as "isUplinkPort"`);
      }
      
      const columnsSetDesc: Map<string, string> = new Map([
        [`txTraffic`, `sum(delta_tx)::bigint as "txTraffic"`],
        [`rxTraffic`, `sum(delta_rx)::bigint as "rxTraffic"`],
        [`txDrops`, `sum(tx_dropped)::bigint as "txDropped"`],
        [`rxDrops`, `sum(rx_dropped)::bigint as "rxDropped"`],
        [`txError`, `sum(tx_error)::bigint as "txError"`],
        [`rxError`, `sum(rx_error)::bigint as "rxError"`],
        [`txPackets`, `sum(delta_tx_packets)::bigint as "txPackets"`],
        [`rxPackets`, `sum(delta_rx_packets)::bigint as "rxPackets"`],
        [`txRate`, `sum((delta_tx)::bigint*8)/${intervalInSeconds}::double precision as "txRate"`],
        [`rxRate`, `sum((delta_rx)::bigint*8)/${intervalInSeconds}::double precision as "rxRate"`]
      ]);

      // Add PoE and loopDetection only for switches (not APs)
      if (!isAp) {
        columnsSetDesc.set('PoE', 'avg(poe)::double precision as "PoE"');
        columnsSetDesc.set('loopDetection', `l.loop_detection_json as "loopDetection"`);
      }

      // Add selected columns based on input
      this.addSelectedColumns(columnsArr, columnsSet);

      const traffic = columnsArr.includes('traffic');
      const errors = columnsArr.includes('errors');
      const connectedTo = columnsArr.includes('connectedto');
      
      const isConnected = infra?.status?.toLowerCase() === 'connected';

      // Build query based on interval
      const query = this.buildStatisticsQuery(
        processInterval,
        macAddress,
        orgId,
        startDate,
        endDate,
        table,
        columnsSet,
        columnsSetDesc,
        columnsArr,
        isAp,
        isConnected
      );

      // this.debug(`infraPortStatistics: Executing build statistics Query: ${query}`);

      this.info(`[SQL] buildStatisticsQuery:\n${query}`);

      const timeQuery = (label: string, promise: Promise<any[]>) => {
        const t = Date.now();
        return promise.then(res => { telPerf(`${label}: ${Date.now() - t}ms`); return res; });
      };

      // Execute statistics query
      let portTrendPromise: Promise<any[]>[] = [];
      portTrendPromise.push(timeQuery('Q1. realtimeStats', this.tmDataSource.execute(query)));

      if (traffic && (graphInterval === 30 || graphInterval === 60 || graphInterval === 1440)) {
        const portTrafficTrendQuery = this.getInfraPerPortTrafficTrend(macAddress, orgId, graphInterval, startDate, endDate, table);
        this.info(`[SQL] portTrafficTrendQuery:\n${portTrafficTrendQuery}`);
        portTrendPromise.push(timeQuery('Q2. trafficTrend', this.tmDataSource.execute(portTrafficTrendQuery)));
      } else {
        portTrendPromise.push(Promise.resolve([]));
      }

      if (errors && (graphInterval === 30 || graphInterval === 60 || graphInterval === 1440)) {
        const portErrorsTrendQuery = this.getInfraPerPortErrorTrend(macAddress, orgId, graphInterval, startDate, endDate, table);
        this.info(`[SQL] portErrorsTrendQuery:\n${portErrorsTrendQuery}`);
        portTrendPromise.push(timeQuery('Q3. errorsTrend', this.tmDataSource.execute(portErrorsTrendQuery)));
      } else {
        portTrendPromise.push(Promise.resolve([]));
      }

      if (connectedTo) {
        let connectedToQuery = '';
        
        if (isAp) {
          connectedToQuery = `
            WITH current_device_site AS (
              SELECT v.site_id
              FROM "Infrastructure" i
              INNER JOIN "Venue" v ON i.venue_id = v.venue_id
              WHERE i.mac_address = '${macAddress}'
                AND i.is_active = true
            ),
            upstream_port AS (
              SELECT port as upstream_port
              FROM device_mapping 
              WHERE device_mac = '${macAddress}'
              AND port != 'wan'
              ORDER BY timestamp DESC
              LIMIT 1
            ),
            all_latest_connections AS (
              SELECT DISTINCT ON (connected_to_mac, port)
                device_mac, connected_to_mac, port, timestamp
              FROM device_mapping
              WHERE connected_to_mac = '${macAddress}'
              ORDER BY connected_to_mac, port, timestamp DESC
            ),
            latest_connections AS (
              SELECT alc.device_mac, alc.connected_to_mac, alc.port, alc.timestamp
              FROM all_latest_connections alc
              INNER JOIN "Infrastructure" i ON alc.device_mac = i.mac_address 
                AND i.is_active = true 
                AND i.enabled = true
              INNER JOIN "Venue" v ON i.venue_id = v.venue_id
              CROSS JOIN current_device_site cds
              WHERE v.site_id = cds.site_id
            )
            SELECT 
              lc.port,
              lc.device_mac as connected_device,
              i.infra_item_id as infra_id,
              i.infra_display_name as infra_name,
              i.infra_type as model,
              i.type as type,
              i.infra_category as infra_category,
              i.status as status,
              i.org_id as org_id,
              CASE 
                WHEN lc.port = 'wan' THEN up.upstream_port
                ELSE null
              END as connected_to_port
            FROM latest_connections lc
            INNER JOIN "Infrastructure" i ON lc.device_mac = i.mac_address 
              AND i.is_active = true 
              AND i.enabled = true
            CROSS JOIN upstream_port up
          `;
        } else {
          connectedToQuery = `
            WITH current_device_site AS (
              SELECT v.site_id
              FROM "Infrastructure" i
              INNER JOIN "Venue" v ON i.venue_id = v.venue_id
              WHERE i.mac_address = '${macAddress}'
                AND i.is_active = true
            ),
            all_latest_connections AS (
              SELECT DISTINCT ON (connected_to_mac, port)
                device_mac, connected_to_mac, port, timestamp
              FROM device_mapping
              WHERE connected_to_mac = '${macAddress}'
              ORDER BY connected_to_mac, port, timestamp DESC
            ),
            latest_connections AS (
              SELECT alc.device_mac, alc.connected_to_mac, alc.port, alc.timestamp
              FROM all_latest_connections alc
              INNER JOIN "Infrastructure" i ON alc.device_mac = i.mac_address 
                AND i.is_active = true 
                AND i.enabled = true
              INNER JOIN "Venue" v ON i.venue_id = v.venue_id
              CROSS JOIN current_device_site cds
              WHERE v.site_id = cds.site_id
            ),
            connected_to_ports AS (
              SELECT DISTINCT ON (lc.device_mac)
                lc.device_mac,
                dm_reverse.port as connected_to_port
              FROM latest_connections lc
              LEFT JOIN (
                SELECT DISTINCT ON (device_mac, connected_to_mac)
                  device_mac, connected_to_mac, port
                FROM device_mapping
                WHERE device_mac = '${macAddress}'
                ORDER BY device_mac, connected_to_mac, timestamp DESC
              ) dm_reverse ON lc.device_mac = dm_reverse.connected_to_mac
              WHERE EXISTS (
                SELECT 1 FROM device_mapping dm_uplink 
                WHERE dm_uplink.device_mac = lc.device_mac 
                AND dm_uplink.connected_to_mac = '${macAddress}'
                AND dm_uplink.is_uplink_port = true
              )
              ORDER BY lc.device_mac, lc.timestamp DESC
            )
            SELECT 
              lc.port,
              lc.device_mac as connected_device,
              i.infra_item_id as infra_id,
              i.infra_display_name as infra_name,
              i.infra_type as model,
              i.type as type,
              i.infra_category as infra_category,
              i.status as status,
              i.org_id as org_id,
              ctp.connected_to_port
            FROM latest_connections lc
            INNER JOIN "Infrastructure" i ON lc.device_mac = i.mac_address 
              AND i.is_active = true 
              AND i.enabled = true
            LEFT JOIN connected_to_ports ctp ON lc.device_mac = ctp.device_mac
          `;
        }
        
        this.info(`[SQL] connectedToQuery:\n${connectedToQuery}`);
        portTrendPromise.push(timeQuery('Q4. connectedTo', this.tmDataSource.execute(connectedToQuery)));
      } else {
        portTrendPromise.push(Promise.resolve([]));
      }

      let [statisticsRes, portTrafficTrendRes, portErrorsTrendRes, connectedToRes] = await Promise.all(portTrendPromise);
      telPerf('T3. Promise.all (stats + traffic + errors + connectedTo queries)');

      // Process port data with trends
      const defaultTrafficData = [
        {"label": new Date(startDate), "rx_bytes": 0, "tx_bytes": 0},
        {"label": new Date(endDate), "rx_bytes": 0, "tx_bytes": 0}
      ];

      const defaultErrorsData = [
        {"label": new Date(startDate), "rx_error": 0, "tx_error": 0},
        {"label": new Date(endDate), "rx_error": 0, "tx_error": 0}
      ];

      // Process traffic trends
      if (traffic && (graphInterval === 30 || graphInterval === 60 || graphInterval === 1440)) {
        if (portTrafficTrendRes?.length) {
          const distinctPorts: string[] = Array.from(new Set(portTrafficTrendRes.map((item: any) => item?.port)));
          portTrafficTrendRes = this.fillDatasetTrafficString(
            this.groupByDataset(portTrafficTrendRes, 'port', ['label', 'tx_bytes', 'rx_bytes']), 
            distinctPorts, 
            defaultTrafficData
          );
        } else {
          portTrafficTrendRes = defaultTrafficData;
        }
      }

      // Process error trends
      if (errors && (graphInterval === 30 || graphInterval === 60 || graphInterval === 1440)) {
        if (portErrorsTrendRes?.length) {
          const distinctPorts: string[] = Array.from(new Set(portErrorsTrendRes.map((item: any) => item?.port)));
          portErrorsTrendRes = this.fillDatasetTrafficString(
            this.groupByDataset(portErrorsTrendRes, 'port', ['label', 'tx_error', 'rx_error']), 
            distinctPorts, 
            defaultErrorsData
          );
        } else {
          portErrorsTrendRes = defaultErrorsData;
        }
      }

      // Process final port data
      const result = await this.fetchPortData(
        statisticsRes,
        {traffic, errors, connectedTo}, 
        portTrafficTrendRes, 
        portErrorsTrendRes,
        connectedToRes,
        defaultTrafficData,
        defaultErrorsData
      );

      response.portsData = result;
      telPerf('T4. fetchPortData + TOTAL getTelData complete');
      return response;

    } catch (error: any) {
      this.error(`infraPortStatistics: Error: `, error);
      Util.throwInternalError(error);
      throw error; // This line won't be reached, but TypeScript needs it
    }
  }

  private addSelectedColumns(columnsArr: string[], columnsSet: Set<string>): void {
    if (columnsArr?.includes('txtraffic')) columnsSet.add('txTraffic');
    if (columnsArr?.includes('rxtraffic')) columnsSet.add('rxTraffic');
    if (columnsArr?.includes('txdrops')) columnsSet.add('txDrops');
    if (columnsArr?.includes('rxdrops')) columnsSet.add('rxDrops');
    if (columnsArr?.includes('txerror')) columnsSet.add('txError');
    if (columnsArr?.includes('rxerror')) columnsSet.add('rxError');
    if (columnsArr?.includes('txpackets')) columnsSet.add('txPackets');
    if (columnsArr?.includes('rxpackets')) columnsSet.add('rxPackets');
    if (columnsArr?.includes('txrate')) columnsSet.add('txRate');
    if (columnsArr?.includes('rxrate')) columnsSet.add('rxRate');
    if (columnsArr?.includes('poe')) columnsSet.add('PoE');
    if (columnsArr?.includes('loopdetection')) columnsSet.add('loopDetection');
  }

  private buildStatisticsQuery(
    interval: number,
    macAddress: string,
    orgId: number,
    startDate: string,
    endDate: string,
    table: string,
    columnsSet: Set<string>,
    columnsSetDesc: Map<string, string>,
    columnsArr: string[],
    isAp: boolean = false,
    isConnected: boolean = false
  ): string {
    if (interval === 0) {
      // When device is connected, limit to last 1h — avoids full-table sort on large history
      const realtimeFilter = isConnected
        ? `AND timestamp >= NOW() - INTERVAL '1 hour'`
        : '';

      // Optimized realtime stats query using window functions
      if (isAp) {
        return `
        SELECT port
        FROM (
          SELECT port,
                 ROW_NUMBER() OVER (PARTITION BY port ORDER BY timestamp DESC) as rn
          FROM ${table}
          WHERE mac_address = '${macAddress}'
            AND org_id = ${orgId}
            ${realtimeFilter}
        ) ranked
        WHERE rn = 1
        `;
      }
      return `
        SELECT poe::double precision as "PoE",
               port,
               is_uplink_port as "isUplinkPort",
               loop_detection_json as "loopDetection"
        FROM (
          SELECT poe, port, is_uplink_port, loop_detection_json,
                 ROW_NUMBER() OVER (PARTITION BY port ORDER BY timestamp DESC) as rn
          FROM ${table}
          WHERE mac_address = '${macAddress}'
            AND org_id = ${orgId}
            ${realtimeFilter}
        ) ranked
        WHERE rn = 1
      `;
    } else {

      // Build selector fields using the same logic as original
      const selectorFields = this.buildSelectorFields(columnsSet, columnsSetDesc);

      if (isAp) {
        return `
          select ${selectorFields.join(',\n')}
          from ${table}
          where org_id = ${orgId} 
            and ${table}.mac_address = '${macAddress}'
            and timestamp >= '${startDate}' 
            and timestamp < '${endDate}'
          group by ${table}.mac_address, ${table}.port
        `;
      } else {
        // Aggregated stats query
        const loopDetection = columnsArr?.includes('loopdetection') ? `loop_detection_json,`: '';

        const lastPortCTE = `
          WITH latest_loop AS (
                SELECT DISTINCT ON (mac_address, port)
                  mac_address,
                  port,
                  ${loopDetection}
                  is_uplink_port
                FROM switch_port_stats_history
                WHERE org_id = ${orgId}
                  AND mac_address = '${macAddress}'
                  AND timestamp >= '${startDate}'
                  AND timestamp < '${endDate}'
                ORDER BY mac_address, port, timestamp DESC
              )
          `;

        const loopJoin = `LEFT JOIN latest_loop l ON ${table}.mac_address = l.mac_address AND ${table}.port = l.port`;

        const loopGroup = columnsArr?.includes('loopdetection')
          ? `, l.loop_detection_json, l.is_uplink_port`
          : `, l.is_uplink_port`;

        return `
          ${lastPortCTE}
          select ${selectorFields.join(',\n')}
          from ${table}
          ${loopJoin}
          where org_id = ${orgId} 
            and ${table}.mac_address = '${macAddress}'
            and timestamp >= '${startDate}' 
            and timestamp < '${endDate}'
          group by ${table}.mac_address, ${table}.port ${loopGroup}
        `;
      }
    }
  }

  private buildSelectorFields(columnsSet: Set<string>, columnsSetDesc: Map<string, string>): string[] {
    return Array.from(columnsSet).map((it: string) => columnsSetDesc.get(it) || it);
  }

  private getInfraPerPortTrafficTrend(
    macAddress: string,
    orgId: number,
    interval: number,
    startDate: string,
    endDate: string,
    table: string
  ): string {
    // console.log(`Time Debug | getSwitchPerPortTrafficTrend | startDate: ${startDate}, endDate: ${endDate}}`)

    let bucket = 'timestamp';
    let tableName = table;
    let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '2 hours' : '5 minutes';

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

    `;
    // console.log(query)
    return query;
  }

  private getInfraPerPortErrorTrend(
    macAddress: string,
    orgId: number,
    interval: number,
    startDate: string,
    endDate: string,
    table: string
  ): string {
    // console.log(`Time Debug | getSwitchPerPortTrafficTrend | startDate: ${startDate}, endDate: ${endDate}}`)

    let bucket = 'timestamp';
    let tableName = table;
    let frequency = interval == 30 || interval == 60 ? '5 minutes' : interval == 1440 ? '2 hours' : '5 minutes';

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

    `;
    // console.log(query)
    return query;
  }

  private groupByDataset(data: any, groupKey: string, axisKeys: string[]): any {
    if (!data?.length) {
      return {};
    }
    return data.reduce((acc: any, it: any) => {
      const group_id = it[groupKey];
      if (!group_id) {
        return acc;
      }
      const item: any = acc[group_id]; 
      if (item) {
        item.push(Util._objectWithProperties(it, axisKeys));
      } else {
        acc[group_id] = [Util._objectWithProperties(it, axisKeys)];
      }
      return acc;
    }, {});
  }

  private fillDatasetTrafficString(data: any, ids: string[], defaultdata: any): any {
    if (!ids) {
      return {};
    }
    
    let res = ids.reduce((acc: any, it: any) => {
      const item: any = data[it];
      if (item) {
        acc[it] = item;
      } else {
        acc[it] = defaultdata;
      }
      return acc;
    }, {});
    return res;
  }

  private async fetchPortData(
    data: any,
    fields: {traffic: boolean, errors: boolean, connectedTo: boolean},
    trafficRes: any,
    errorsRes: any,
    connectedToRes: any,
    defaultTrafficData: any,
    defaultErrorsData: any
  ): Promise<any> {
    data.map((item: any) => {
      let {traffic, errors, connectedTo} = fields;

      // Traffic Graph Trend
      if (traffic) {
        const trafficObj = trafficRes?.[item.port] ?? defaultTrafficData;
        item.traffic = trafficObj;
      }

      // Errors Graph Trend
      if (errors) {
        const errorsObj = errorsRes?.[item.port] ?? defaultErrorsData;
        item.errors = errorsObj;
      }

      // Connected To
      if (connectedTo && connectedToRes) {
        const connectedToObj = connectedToRes?.find((it: any) => it.port === item.port);
        if (connectedToObj) {
          item.connectedTo = {
            device_mac: connectedToObj.connected_device,
            infra_id: connectedToObj.infra_id,
            infra_name: connectedToObj.infra_name,
            model: connectedToObj.model,
            type: connectedToObj.type,
            infra_category: connectedToObj.infra_category,
            status: connectedToObj.status,
            org_id: connectedToObj.org_id
          };
          
          // Add connected_to_port only if it exists
          if (connectedToObj.connected_to_port) {
            item.connectedTo.connected_to_port = connectedToObj.connected_to_port;
          }
        } else {
          item.connectedTo = null;
        }
      }
    });
    return data;
  }

}
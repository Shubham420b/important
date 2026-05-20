import { injectable, BindingScope, inject } from "@loopback/core";
import moment from "moment";
import { graphTableSingleDaySuffix, freqOneDay, bucketRange, freqMultiDay } from "../constants";
import { DbDataSource } from "../datasources";
import { BaseLogger } from "../logging";
import { InfraGraphQueryBuilder, OrgGraphQueryBuilder, VenueGraphQueryBuilder } from "./datagrid/graph-queries";
import { CacheBindings, ClientTrafficCache, InfraClientCache, InfraConnectivityCache, InfraTrafficCache } from "../components";
import { NULL } from "@loopback/repository";

@injectable({scope: BindingScope.SINGLETON})
export class GraphService extends BaseLogger {
    constructor(
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject('services.venue-graph-query-builder') private venueGraphQuery: VenueGraphQueryBuilder,
        @inject('services.infra-graph-query-builder') private infraGraphQuery: InfraGraphQueryBuilder,
        @inject(CacheBindings.INFRA_CONNECTIVITY_CACHE) private infraConnectivityCache: InfraConnectivityCache,
        @inject(CacheBindings.INFRA_CLIENT_CACHE) private infraClientCache: InfraClientCache,
        @inject(CacheBindings.INFRA_TRAFFIC_CACHE) private infraTrafficCache: InfraTrafficCache,
        @inject(CacheBindings.CLIENT_TRAFFIC_CACHE) private clientTrafficCache: ClientTrafficCache,

    ) {
        super({method:'graphservice', identifier:'graphservice'})
    }

    async getTrafficForVenue(venueIds: string, startDate: string, endDate: string, timezoneOffset: string) {
        let graphDataUplinkQuery: string;
        let graphDataDownlinkQuery: string;
        let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'

        let table_name = `new_traffic_${graphTableSingleDaySuffix}_venue`
        let frequency = freqOneDay
        let graphDataQuery = this.venueGraphQuery.getTrafficGraphForVenue({frequency, bucket_name, table_name, startDate, endDate, venueIds})

        // graphDataUplinkQuery = `select timestamp as label, rx_bytes, tx_bytes from (
        //     select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (${venueIds}
        //     ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'up%' group by timestamp
        //     ) as graph_data;`

        // graphDataDownlinkQuery = `select timestamp as label, rx_bytes, tx_bytes from (
        // select coalesce(round(sum(avg_tx_bytes::numeric),2)::double precision,0) as rx_bytes, coalesce(round(sum(avg_rx_bytes::numeric),2)::double precision,0) as tx_bytes, time_bucket_gapfill('${frequency}', ${bucket_name}) as timestamp from ${table_name} where venue_id in (${venueIds}
        // ) and  ${bucket_name} >= '${startDate}' and ${bucket_name} <= '${endDate}' and traffic_type LIKE 'down%' group by timestamp
        // ) as graph_data;`
        // console.log(graphDataUplinkQuery)

        //console.log(graphDataQuery)
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            return [res, this.createDataset(res, {rx_bytes: 0, tx_bytes: 0})]
            // var res: any = await Promise.all([
            //     this.DataSource.execute(graphDataUplinkQuery),
            //     this.DataSource.execute(graphDataDownlinkQuery)
            // ])
        } catch (e) {
            this.error(`getVenues: Error in fetching traffic for venues ${venueIds} : ${JSON.stringify(e)}`);
            res = [];
            res[0] =
                [
                    {
                        "label": new Date(startDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0
                    },
                    {
                        "label": new Date(endDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0
                    },
                ];
            res[1] = res[0]
            return res;
        }
        return res;
    }

    async getClientsForVenue(venueIds: string, startDate: string, endDate: string, timezoneOffset: string) {

        let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'

        let table_name = `userdevice_count_${graphTableSingleDaySuffix}_venue`
        let frequency = freqOneDay

        let graphDataQuery = this.venueGraphQuery.getClientGraphForVenue({frequency, bucket_name, table_name, startDate, endDate, venueIds})

        try {
            var res: any = await this.DataSource.execute(graphDataQuery);
        } catch (e) {
            this.error(`getVenues: Error in fetching userdeviceTrend for venues ${venueIds} : ${JSON.stringify(e)}`);
            res =
                [
                    {
                        "label": new Date(startDate),
                        "device_count": 0
                    },
                    {
                        "label": new Date(endDate),
                        "device_count": 0
                    }
                ];
            return res;
        }

        return res;
    }

    async getTrafficForInfra(macAddress: string, status: string, infraCategory: number, startDate: string, endDate: string, timezoneOffset: string, orgId: number, venueId: number) {
        let result = Util.processDate(startDate || moment().format(), endDate || moment().format(), parseInt(timezoneOffset) || 0,true, false)
        startDate = result.startDate
        endDate = result.endDate
        let responseObj = {} as any;

        if (status == 'demo') {
            responseObj['uplink'] =
                [
                    {
                        "label": new Date(startDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0,
                        "device_serial": macAddress
                    },
                    {
                        "label": new Date(endDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0,
                        "device_serial": macAddress
                    }
                ]
            responseObj['downlink'] = responseObj['uplink']

            return responseObj;
        }

        let bucket_name = 'bucket_30_m'

        let table_name = `traffic_avg_${graphTableSingleDaySuffix}_infra`
        let frequency = freqOneDay

        let uplink_name = Number(infraCategory) == 1 ? 'up%' : 'eth%'
        let params = {frequency, bucket_name, table_name, startDate, endDate, macAddress, venueId, orgId};
        let upLinkQuery = this.infraGraphQuery.getUplinkQueryForInfra({params})

        let downLinkQuery = this.infraGraphQuery.getDownlinkQueryForInfra({params})
        try {
            var res: any = await Promise.all([
                this.DataSource.execute(upLinkQuery),
                this.DataSource.execute(downLinkQuery)
            ])
        } catch (e) {
            this.error(`getInfras: Error in fetching traffic for infra ${macAddress} : ${JSON.stringify(e)}`);
            responseObj['uplink'] =
                [
                    {
                        "label": new Date(startDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0,
                        "device_serial": macAddress
                    },
                    {
                        "label": new Date(endDate),
                        "rx_bytes": 0,
                        "tx_bytes": 0,
                        "device_serial": macAddress
                    },
                ];
            responseObj['downlink'] = responseObj['uplink'] 

            return responseObj;
        }

        responseObj['uplink'] = Util.add30minutesToLabel(res[0]) 
        responseObj['downlink'] = Util.add30minutesToLabel(res[1])

        return responseObj;
    }

    async getClientsForInfra(macAddress: string, status: string, startDate: string, endDate: string, timezoneOffset: string, orgId: number, venueId: number) {
        let result = Util.processDate(startDate || moment().format(), endDate || moment().format(), parseInt(timezoneOffset) || 0,true,false)
        startDate = result.startDate
        endDate = result.endDate
        let graphDataQuery;
        var responseObj = {} as any;

        if(status == 'demo') {
            responseObj["userdeviceTrend"] = 
                [
                    {
                        "label": new Date(startDate),
                        "device_count": 0
                    },
                    {
                        "label": new Date(endDate),
                        "device_count": 0
                    }
                ];
            return responseObj;
        }

        let bucket_name = 'bucket_30_m'

        let table_name =  `userdevice_count_${graphTableSingleDaySuffix}_infra`;
        let frequency =  freqOneDay;
        graphDataQuery =  this.infraGraphQuery.getClientGraphForInfra({frequency, bucket_name, table_name, startDate, endDate, macAddress, venueId, orgId})

        // graphDataQuery = 
        //             `
        //             with res as(select  bucket_30_m,
        //                 unnest(mac_list) as mac
        //                 from ${table_name}  where device_serial = '${macAddress}' and org_id = ${orgId} and venue_id = ${venueId} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
        //                ),
        //                vals as(
        //               select time_bucket('${frequency}',bucket_30_m, '${timezoneOffset} minutes'::INTERVAL) as label,
        //                     count(distinct mac)::integer as device_count from res
        //                             group by label
        //                ),
        //                ideal_series as (
        //                    SELECT * from generate_series(
        //                       '${startDate}',
        //                       '${endDate}', INTERVAL '${frequency}'
        //                     )
        //                )
        //                select generate_series as label, coalesce(device_count, 0) as device_count from ideal_series ids
        //                 left join vals vs
        //                 on(vs.label = ids.generate_series)
        //                   order by ids.generate_series asc
        //             `

        try {
            var res: any = await this.DataSource.execute(graphDataQuery)
        } catch (e) {
            this.error(`getInfras: Error in fetching userdeviceTrend for infra ${macAddress} : ${JSON.stringify(e)}`);
            responseObj["userdeviceTrend"] =
                [
                    {
                        "label": new Date(startDate),
                        "device_count": 0
                    },
                    {
                        "label": new Date(endDate),
                        "device_count": 0
                    }
                ];
            return responseObj;
        }
        responseObj["userdeviceTrend"] =  res;
        return responseObj;
    }
    async getTrafficForVenues(venueIds: number[], startDate: string, endDate: string, timezoneOffset: string, rollup:boolean = false) {
        if(!venueIds || !venueIds?.length){
            return {};
        }
        // let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'
        let intervalInSeconds = 24 * 60 * 60

        let table_name = `new_traffic_${graphTableSingleDaySuffix}_venue`
        let frequency = bucketRange//freqOneDay
        let graphDataQuery = this.venueGraphQuery.getTrafficGraphForMultipleVenues({frequency, bucket_name, table_name, startDate, endDate, venueIds, intervalInSeconds, rollup})
        //console.log(graphDataQuery)
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            const defaulData: any = [{"label": new Date(startDate),"rx_bytes": 0,"tx_bytes": 0},{"label": new Date(endDate),"rx_bytes": 0,"tx_bytes": 0}]
            return this.fillDatasetTraffic(this.groupByDataset(res, 'venue_id', ['label', 'rx_bytes','tx_bytes']),venueIds,{rx_bytes: 0, tx_bytes: 0},[defaulData,defaulData])
        } catch (e) {
            this.error(`getVenues: Error in fetching traffic for venues ${venueIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }
    async getClientsForVenues(venueIds: number[], startDate: string, endDate: string, timezoneOffset: string, rollup:boolean = false) {
        if(!venueIds || !venueIds?.length){
            return {};
        }
        //let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'

        let table_name = `userdevice_count_${graphTableSingleDaySuffix}_venue`
        let frequency = bucketRange//freqOneDay


        let graphDataQuery = this.venueGraphQuery.getClientGraphForMultipleVenues({frequency, bucket_name, table_name, startDate, endDate, venueIds, rollup})
        //console.log(graphDataQuery)
        try {
            var res: any = await this.DataSource.execute(graphDataQuery);
            return this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['label', 'device_count']),venueIds,[{"label": new Date(startDate),"device_count": 0},{"label": new Date(endDate),"device_count": 0}])
       
        } catch (e) {
            this.error(`getVenues: Error in fetching userdeviceTrend for venues ${venueIds} : ${JSON.stringify(e)}`);
            return {};
        }
    }
    async getTrafficForInfras(items: [{venueId: number, macAddress: string,status: string}], startDate: string, endDate: string, timezoneOffset: string) {
        if(!items?.length){
            return {}
        }
        const defaulData: any = [{"label": new Date(startDate),"rx_bytes": 0,"tx_bytes": 0},{"label": new Date(endDate),"rx_bytes": 0,"tx_bytes": 0}]

        //let result = Util.processDate(startDate || moment().format(), endDate || moment().format(), parseInt(timezoneOffset) || 0,true, false)
        let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

      //  let bucket_name = 'bucket_30_m'
       // let intervalInSeconds = 24 * 60 * 60
        const deviceSerials = items.map((it: any) => it.macAddress).filter((it: any) => it)
        const infraItems = items.filter((it: any) => it.status == 'connected' || it.status == 'disconnected')

       // const infra = items.filter((it: any) => it.status == 'connected' || it.status == 'disconnected').map((it: any) => `('${it.macAddress}',${it.venueId})`)
        if(!infraItems.length){
            return this.fillDatasetTraffic(this.groupByDataset([], 'device_serial', ['label', 'rx_bytes','tx_bytes']),deviceSerials,{rx_bytes: 0, tx_bytes: 0},[defaulData,defaulData])
        }
        // let table_name = `traffic_avg_${graphTableSingleDaySuffix}_infra`
        // let frequency = bucketRange//freqOneDay

        // let graphDataQuery = this.infraGraphQuery.getTrafficGraphForMultipleInfras({frequency, bucket_name, table_name, startDate, endDate, infraItems.map((it: any) => `('${it.macAddress}',${it.venueId})`), intervalInSeconds})

        try {
            var res: any = await this.infraTrafficCache.get(infraItems, startDate, endDate);
            //this.DataSource.execute(graphDataQuery)
            return this.fillDatasetTraffic(this.groupByDataset(res, 'device_serial', ['label', 'rx_bytes','tx_bytes']),deviceSerials,{rx_bytes: 0, tx_bytes: 0},[defaulData,defaulData])
        } catch (e) {
            this.error(`getInfras: Error in fetching traffic for infra : ${JSON.stringify(e)}`);
            return {};
        }
    }
    async getTrafficForClients(macs: string[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!macs?.length){
            return {}
        }
        const defaulData: any = [{"label": new Date(startDate),"rx_bytes": 0,"tx_bytes": 0},{"label": new Date(endDate),"rx_bytes": 0,"tx_bytes": 0}]

        //let result = Util.processDate(startDate || moment().format(), endDate || moment().format(), parseInt(timezoneOffset) || 0,true, false)
        let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        try {
            var res: any = await this.clientTrafficCache.get(macs, startDate, endDate);
            //this.DataSource.execute(graphDataQuery)
            return this.fillDatasetTrafficString(this.groupByDataset(res, 'mac', ['label', 'rx_bytes','tx_bytes']),macs,defaulData)
        } catch (e) {
            this.error(`getClients: Error in fetching traffic for clients : ${JSON.stringify(e)}`);
            return {};
        }
    }
    async getClientsForInfras(items: [{venueId: number, macAddress: string,status: string}],startDate: string, endDate: string, timezoneOffset: string) {
        if(!items?.length){
            return {}
        }
        const defaulData = [
                        {
                            "label": new Date(startDate),
                            "device_count": 0
                        },
                        {
                            "label": new Date(endDate),
                            "device_count": 0
                        }
                    ];
        //let result = Util.processDate(startDate || moment().format(), endDate || moment().format(), parseInt(timezoneOffset) || 0,true,false)
        let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate
        const deviceSerials = items.map((it: any) => it.macAddress).filter((it: any) => it)
        const onlineInfraItems = items.filter((it: any) => it.status == 'connected' || it.status == 'disconnected')
        if(!onlineInfraItems.length){
            return this.fillDatasetClientInfra(this.groupByDataset([], 'device_serial', ['label','device_count']),deviceSerials,{device_count: 0},defaulData)
        }


        // let bucket_name = 'bucket_30_m'

        // let table_name =  `userdevice_count_${graphTableSingleDaySuffix}_infra`;
        // let frequency =  bucketRange//freqOneDay;
        
        // graphDataQuery = this.infraGraphQuery.getClientGraphForMultipleInfras({frequency, bucket_name, table_name, startDate, endDate, infra})
        
        // console.log(graphDataQuery)
        try {
            var res: any = await this.infraClientCache.get(onlineInfraItems, startDate, endDate);//this.DataSource.execute(graphDataQuery);
            return this.fillDatasetClientInfra(this.groupByDataset(res, 'device_serial', ['label', 'device_count']),deviceSerials,{device_count: 0},defaulData)
        } catch (e) {
            this.error(`getInfras: Error in fetching userdeviceTrend for infra : ${JSON.stringify(e)}`);
            return {}
        }
    }
    createDataset = (data: any, yAxisData: any) => {
        return data.map((it: any) => {
            return {label: it.label, ...yAxisData}
        })
    }
    groupByDataset = (data: any, groupKey: string, axisKeys: string[]) => {
        if(!data?.length){
            return {};
        }
        return data.reduce((acc: any, it: any) => {
            const group_id = it[groupKey];
            if(!group_id){
                return acc;
            }
            const item: any = acc[group_id]; 
            if(item){
                item.push(Util._objectWithProperties(it, axisKeys))
            }else{
                acc[group_id] = [Util._objectWithProperties(it, axisKeys)]
            }
            return acc;
        }, {})
    }
    fillDatasetTraffic = (data: any,  ids: number[], yAxisData: any, defaultdata: any) => {
        if(!ids){
            return {};
        }
        return ids.reduce((acc: any, it: any) => {
            const item: any = data[it];
            if(item){
                acc[it] = [item, this.createDataset(item, yAxisData)]
            }else{
                acc[it] = defaultdata;
            }
            return acc;
        }, {})
    }
    fillDatasetTrafficString = (data: any,  ids: string[], defaultdata: any) => {
        if(!ids){
            return {};
        }
        
        let res = ids.reduce((acc: any, it: any) => {
            const item: any = data[it];
            if(item){
                acc[it] = item
            }else{
                acc[it] = defaultdata;
            }
            return acc;
        }, {})
        return res
    }

    fillDatasetClient = (data: any,  ids: number[],defaultdata: any) => {
        if(!ids){
            return {};
        }
        return ids.reduce((acc: any, it: any) => {
            acc[it] = data[it] || defaultdata;
            return acc;
        }, {})
    }
    fillDatasetClientInfra = (data: any,  ids: number[], yAxisData: any, defaultdata: any) => {
        if(!ids){
            return {};
        }
        return ids.reduce((acc: any, it: any) => {
            acc[it] =  data[it] || defaultdata;
            return acc;
        }, {})
    }

    async getTrafficForOrgs(orgIds: number[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!orgIds){
            return {};
        }
        let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'

        let table_name = `new_traffic_${graphTableSingleDaySuffix}_org`
        let frequency = bucketRange//freqOneDay
        let intervalInSeconds = 24 * 60 * 60
        let graphDataQuery = this.orgGraphQuery.getTrafficTrendForMultipleOrgs({frequency, bucket_name, table_name, orgIds, startDate, endDate, intervalInSeconds})
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            const defaulData: any = [{"label": new Date(startDate),"rx_bytes": 0,"tx_bytes": 0},{"label": new Date(endDate),"rx_bytes": 0,"tx_bytes": 0}]
            return this.fillDatasetTraffic(this.groupByDataset(res, 'org_id', ['label', 'rx_bytes','tx_bytes']),orgIds,{rx_bytes: 0, tx_bytes: 0},[defaulData,defaulData])
        } catch (e) {
            this.error(`getOrgs: Error in fetching traffic for orgs ${orgIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }

    async getClientsForOrgs(orgIds: number[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!orgIds){
            return {};
        }
        let result = Util.processDate(startDate, endDate, parseInt(timezoneOffset) || 0, true)
        startDate = result.startDate
        endDate = result.endDate

        let bucket_name = 'bucket_30_m'

        let table_name = `userdevice_count_${graphTableSingleDaySuffix}_org`
        let frequency = bucketRange//freqOneDay


        let graphDataQuery = this.orgGraphQuery.getClientTrendForMultipleOrgs({frequency, bucket_name, table_name, orgIds, startDate, endDate})
        try {
            var res: any = await this.DataSource.execute(graphDataQuery);
            return this.fillDatasetClient(this.groupByDataset(res, 'org_id', ['label', 'device_count']),orgIds,[{"label": new Date(startDate),"device_count": 0},{"label": new Date(endDate),"device_count": 0}])
       
        } catch (e) {
            this.error(`getOrgs: Error in fetching userdeviceTrend for orgs ${orgIds} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getCloudConnectivityForOrgs(orgIds: number[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!orgIds){
            return {};
        }

        let bucket_name = 'bucket_1_day'

        let table_name = `venue_connection_time_1_day`
        let frequency = freqMultiDay
        let graphDataQuery = this.orgGraphQuery.getCloudConnectivityForMultipleOrgs({frequency, bucket_name, table_name, orgIds, startDate, endDate})
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            res = Util.adjustTimeWithOffset(res, Number(timezoneOffset))
            const generateDefaultData = (endDate: string | Date, timezoneOffset: number) => {
                const baseDate = new Date(endDate);
                baseDate.setMinutes(baseDate.getMinutes() + timezoneOffset);
                return Array.from({ length: 7 }, (_, i) => {
                    const adjustedDate = new Date(baseDate);
                    adjustedDate.setDate(baseDate.getDate() - 7 + i);
                    return {
                        label: adjustedDate,
                        connectedTime: 0,
                        percentageConnected: 0
                    };
                })};
            const defaulData: any = generateDefaultData(endDate, Number(timezoneOffset))
            let data = this.fillDatasetClient(this.groupByDataset(res, 'org_id', ['label', 'connectedTime','percentageConnected']),orgIds,defaulData) 
            return data
        } catch (e) {
            this.error(`getOrgs: Error in fetching cloud connectivity trend for orgs ${orgIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }

    async getCloudConnectivityForVenues(venueIds: number[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!venueIds || !venueIds?.length){
            return {};
        }
 
        let bucket_name = 'bucket_1_day'

        let table_name = `venue_connection_time_1_day`
        let frequency = freqMultiDay
        let graphDataQuery = this.venueGraphQuery.getCloudConnectivityForMultipleVenues({frequency, bucket_name, table_name, venueIds, startDate, endDate})
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            res = Util.adjustTimeWithOffset(res, Number(timezoneOffset))
            const generateDefaultData = (endDate: string | Date, timezoneOffset: number) => {
                const baseDate = new Date(endDate);
                baseDate.setMinutes(baseDate.getMinutes() + timezoneOffset);
                return Array.from({ length: 7 }, (_, i) => {
                    const adjustedDate = new Date(baseDate);
                    adjustedDate.setDate(baseDate.getDate() - 7 + i);
                    return {
                        label: adjustedDate,
                        connectedTime: 0,
                        percentageConnected: 0
                    };
                })};
            const defaulData: any = generateDefaultData(endDate, Number(timezoneOffset))
            let data = this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['label', 'connectedTime','percentageConnected']),venueIds,defaulData) 
            return data
        } catch (e) {
            this.error(`getOrgs: Error in fetching cloud connectivity trend for venues ${venueIds} : `,e);
            return {}
        }
    }

    async getCloudConnectivityForInfras(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string, timezoneOffset: string) {
        if(!infraItems){
            return {};
        }
        const infraIds = infraItems.map((item: {macAddress: string, venueId: number}) => item.macAddress).filter((it: any) => it);
        const _infraItems = infraItems.filter((it: any) => it.status == 'connected' || it.status == 'disconnected')

        try {
            var res :any=  await this.infraConnectivityCache.get(_infraItems, startDate, endDate, timezoneOffset)
            const generateDefaultData = (endDate: string | Date, timezoneOffset: number) => {
                const baseDate = new Date(endDate);
                baseDate.setMinutes(baseDate.getMinutes() + timezoneOffset);
                return Array.from({ length: 7 }, (_, i) => {
                    const adjustedDate = new Date(baseDate);
                    adjustedDate.setDate(baseDate.getDate() - 7 + i);
                    return {
                        label: adjustedDate,
                        connectedTime: 0,
                        percentageConnected: 0
                    };
                })};
            const defaulData: any = generateDefaultData(endDate, Number(timezoneOffset))
            return this.fillDatasetTrafficString(this.groupByDataset(res, 'mac_address', ['label', 'connectedTime','percentageConnected']),infraIds,defaulData)
        } catch (e) {
            this.error(`getOrgs: Error in fetching cloud connectivity trend for infras ${infraIds} : `,e);
            return {}
        }
    }

    async getUptimeForOrgs(orgIds: number[]) {
        if(!orgIds){
            return {};
        }
        let graphDataQuery = this.orgGraphQuery.getUptimeForMultipleOrgs({orgIds})
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            const defaulData: any = [{"uptimeReported": 0}]
            let data = this.fillDatasetClient(this.groupByDataset(res, 'org_id', ['uptimeReported']),orgIds,[defaulData]) 
            return data
        } catch (e) {
            this.error(`getOrgs: Error in fetching uptime for orgs ${orgIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }

    async getUptimeForVenues(venueIds: number[]) {
        if(!venueIds){
            return {};
        }
        let graphDataQuery = this.venueGraphQuery.getUptimeForMultipleVenues({venueIds})
        try {
            var res =  await this.DataSource.execute(graphDataQuery)
            const defaulData: any = [{"uptimeReported": 0}]
            let data = this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['uptimeReported']),venueIds,[defaulData]) 
            return data
        } catch (e) {
            this.error(`getOrgs: Error in fetching uptime for venues ${venueIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }

    async getRebootTrendForVenues(venueIds: number[], startDate: string, endDate: string, timezoneOffset: string, isShastaAdmin: boolean) {
        if(!venueIds || !venueIds?.length){
            return {};
        }

        let bucket_name = 'bucket_30_m'

        let table_name = `reboots_${graphTableSingleDaySuffix}_venue`
        let frequency = freqMultiDay
        let graphDataQuery = this.venueGraphQuery.getRebootTrendForMultipleVenues({frequency, bucket_name, table_name, startDate, endDate, venueIds, isShastaAdmin})
        //console.log(graphDataQuery)
        try {
            var res =  await this.DataSource.execute(graphDataQuery)

            const generateDefaultData = (endDate: string | Date, timezoneOffset: number) => {
                const baseDate = new Date(endDate);
                baseDate.setSeconds(baseDate.getSeconds() + 1);
                return Array.from({ length: 7 }, (_, i) => {
                    const adjustedDate = new Date(baseDate);
                    adjustedDate.setDate(baseDate.getDate() - 7 + i);
                    if (isShastaAdmin) {
                        return {
                            label: adjustedDate,
                            total: 0, factory: 0, reboot: 0, upgrade: 0, transfer: 0, certupdate: 0, fixedconfig: 0, bdfUpdated: 0, shasta_wd: 0, upgradefailed: 0, crashlog: 0, coldboot: 0
                        };
                    } else {
                        return {
                            label: adjustedDate,
                            total: 0, admin: 0, unexpected: 0
                        };
                    }
                })
            };
            const defaulData: any = generateDefaultData(endDate, Number(timezoneOffset))
            
            if (isShastaAdmin) {
                return this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['label', 'total', 'factory', 'reboot', 'upgrade', 'transfer', 'certupdate', 'fixedconfig', 'bdfUpdated', 'shasta_wd', 'upgradefailed', 'crashlog', 'coldboot']),venueIds,defaulData)
            } else {
                return this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['label', 'total', 'admin', 'unexpected']),venueIds,defaulData)
            }
        } catch (e) {
            this.error(`getRebootTrendForVenues: Error in fetching reboot trend for venues ${venueIds} : ${JSON.stringify(e)}`);
            return {}
        }
    }
    
    async getPeakTemperature(venueIds: number[]) {
        if(!venueIds || !venueIds?.length){
            return {};
        }
        let peakTemperatureQuery = this.venueGraphQuery.getPeakTemperature({venueIds})
        try {
            var res = await this.DataSource.execute(peakTemperatureQuery)
            var defaulData: any = [{"peak_temperature": 0,"peak_severity": 1,"min_temperature": 0,"min_severity": 1,"avg_temperature": 0,"avg_severity": 1}]
            
            return this.fillDatasetClient(this.groupByDataset(res, 'venue_id', ['peak_temperature','peak_severity','min_temperature','min_severity','avg_temperature','avg_severity']),venueIds,defaulData)
        } catch (e) {
            this.error(`getPeakTemperature: Error in fetching peak temperature data for venues ${venueIds} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getTemperatureForInfras(infraItems: {infraItemId: number}[]) {
        if(!infraItems){
            return {};
        }
        const infraIds = infraItems.map((item: {infraItemId: number}) => item.infraItemId).filter((it: any) => it);

        const temperatureQuery = this.infraGraphQuery.getTemperatureForInfras({infraIds})
        try {
            var res = await this.DataSource.execute(temperatureQuery)
            var defaulData: any = [{"temperature": 0,"severity": 1}]
            
            return this.fillDatasetClient(this.groupByDataset(res, 'infra_id', ['temperature','severity']),infraIds,defaulData)
        } catch (e) {
            this.error(`getTemperatureForInfras: Error in fetching temperature for infras ${infraIds} : ${JSON.stringify(e)}`);
            return {};
        }

    }

    async getSpeedForInfras(infraItems: {infraItemId: number}[]) {
        if(!infraItems){
            return {};
        }
        const infraIds = infraItems.map((item: {infraItemId: number}) => item.infraItemId).filter((it: any) => it);

        const speedQuery = this.infraGraphQuery.getSpeedForInfras({infraIds})
        try {
            var res = await this.DataSource.execute(speedQuery)
            var defaulData: any = [{"speed": null}]
            
            var finalRes = this.fillDatasetClient(this.groupByDataset(res, 'infra_id', ['speed']),infraIds,defaulData)
            return finalRes
        } catch (e) {
            this.error(`getSpeedForInfras: Error in fetching speed for infras ${infraIds} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getConnectedToForInfras(infraItems: {infraItemId: number, macAddress: string, infraCategory: number}[]) {
        if(!infraItems){
            return {};
        }

        const macAddresses = infraItems
            .map((item: {infraItemId: number, macAddress: string}) => `'${item.macAddress}'`)
            .filter((it: any) => it && it !== "''");
        const infraIds = infraItems.map((item: {infraItemId: number, macAddress: string}) => item.infraItemId).filter((it: any) => it);

        if (!macAddresses.length) {
            return {};
        }

        // Create mapping from macAddress to infraItemId
        const macToInfraIdMap: {[key: string]: number} = {};
        infraItems.forEach(item => {
            if (item.macAddress) {
                macToInfraIdMap[item.macAddress] = item.infraItemId;
            }
        });

        const connectedToQuery = this.infraGraphQuery.getConnectedToForInfras({macAddresses})
        try {
            var res = await this.DataSource.execute(connectedToQuery)
            
            // Transform the result to map by infraItemId using device_mac to find the correct infra
            const connectedToMap: {[key: number]: {connectedTo: any}} = {};
            
            if (res && res.length > 0) {
                res.forEach((row: any) => {
                    const deviceMac = row.device_mac;
                    const infraItemId = macToInfraIdMap[deviceMac];
                    
                    if (infraItemId) {
                        connectedToMap[infraItemId] = {
                            connectedTo: {
                                port: row.port || null,
                                connected_to: row.connected_to || null,
                                infra_id: row.connected_infra_id || null,
                                infra_name: row.infra_name || null,
                                model: row.model || null,
                                type: row.type || null,
                                infra_category: row.infra_category || null,
                                status: row.status || null,
                                org_id: row.org_id || null
                            }
                        };
                    }
                });
            }

            // Fill default data for infraIds that don't have connected devices
            const defaultData = {
                connectedTo: {
                    port: null,
                    connected_to: null,
                    infra_id: null,
                    infra_name: null,
                    model: null,
                    type: null,
                    infra_category: null,
                    status: null,
                    org_id: null
                }
            };
            const finalRes: {[key: number]: {connectedTo: any}} = {};
            
            infraIds.forEach((infraId: number) => {
                finalRes[infraId] = connectedToMap[infraId] || defaultData;
            });

            return finalRes;
        } catch (e) {
            this.error(`getConnectedToForInfras: Error in fetching connected to data for infras ${infraIds} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getClientsCountForInfras(infraItems: {macAddress: string}[]): Promise<Record<string, number>> {
        if (!infraItems || !infraItems.length) {
            return {};
        }
        
        const macAddresses = infraItems
            .map((item: {macAddress: string}) => item.macAddress)
            .filter((mac: string) => mac)
            .map((mac: string) => `'${mac}'`)
            .join(',');
        
        if (!macAddresses) {
            return {};
        }
        
        const query = `
            SELECT 
                device_serial,
                count(*)::integer as clients_count
            FROM device_realtime_clients_new
            WHERE userdevice_status = 'connected'
                AND device_serial IN (${macAddresses})
            GROUP BY device_serial
        `;
        
        try {
            const res = await this.DataSource.execute(query);
            return res.reduce((map: Record<string, number>, row: any) => {
                map[row.device_serial] = row.clients_count;
                return map;
            }, {});
        } catch (e) {
            this.error(`getClientsCountForInfras: Error in fetching clients count: ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getClientsCountForVenues(venueIds: number[]): Promise<Record<number, number>> {
        if (!venueIds || !venueIds.length) {
            return {};
        }
        
        const venueIdList = venueIds.join(',');
        
        const query = `
            WITH venue_rollup AS (
                SELECT
                    v.venue_id AS root_venue_id,
                    v.venue_id AS src_venue_id
                FROM "Venue" v
                WHERE v.venue_id IN (${venueIdList})

                UNION ALL

                SELECT
                    v.venue_id AS root_venue_id,
                    c.child_id AS src_venue_id
                FROM "Venue" v
                CROSS JOIN LATERAL unnest(v.children) AS c(child_id)
                WHERE v.venue_type = 1
                    AND v.venue_id IN (${venueIdList})
            )
            SELECT 
                r.root_venue_id AS venue_id,
                count(*)::integer as clients_count
            FROM venue_rollup r
            INNER JOIN device_realtime_clients_new drc
                ON r.src_venue_id = drc.venue_id
            WHERE drc.userdevice_status = 'connected'
                AND drc.client_type = 'wireless'
            GROUP BY r.root_venue_id
        `;
        
        try {
            const res = await this.DataSource.execute(query);
            return res.reduce((map: Record<number, number>, row: any) => {
                map[row.venue_id] = row.clients_count;
                return map;
            }, {});
        } catch (e) {
            this.error(`getClientsCountForVenues: Error in fetching clients count: ${JSON.stringify(e)}`);
            return {};
        }
    }

    async getClientsCountForOrgs(orgIds: number[]): Promise<Record<number, number>> {
        if (!orgIds || !orgIds.length) {
            return {};
        }
        
        const orgIdList = orgIds.join(',');
        
        const query = `
            WITH org_rollup AS (
                SELECT
                    o.org_id AS root_org_id,
                    o.org_id AS src_org_id
                FROM "Organization" o
                WHERE o.org_id IN (${orgIdList})

                UNION ALL

                SELECT
                    o.org_id AS root_org_id,
                    c.child_id AS src_org_id
                FROM "Organization" o
                CROSS JOIN LATERAL unnest(o.children) AS c(child_id)
                WHERE o.org_type_id = 2
                    AND o.org_id IN (${orgIdList})
            )
            SELECT 
                r.root_org_id AS org_id,
                count(*)::integer as clients_count
            FROM org_rollup r
            INNER JOIN device_realtime_clients_new drc
                ON r.src_org_id = drc.org_id
            WHERE drc.userdevice_status = 'connected'
                AND drc.client_type = 'wireless'
            GROUP BY r.root_org_id
        `;
        
        try {
            const res = await this.DataSource.execute(query);
            return res.reduce((map: Record<number, number>, row: any) => {
                map[row.org_id] = row.clients_count;
                return map;
            }, {});
        } catch (e) {
            this.error(`getClientsCountForOrgs: Error in fetching clients count: ${JSON.stringify(e)}`);
            return {};
        }
    }
}
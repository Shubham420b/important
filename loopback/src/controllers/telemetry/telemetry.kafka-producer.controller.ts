/*
- Telemtery Infra APIs
*/

import {
    authenticate, AuthenticationBindings
} from '@loopback/authentication';

import {
    inject
} from '@loopback/core';

import {
    repository
} from '@loopback/repository';

import {
    del,
    param,
    post,
    put,
    Request,
    requestBody,
    Response,
    response,
    RestBindings,
    tags
} from '@loopback/rest';

import {
    BaseLogger
} from '../../logging';

import {
    DbDataSource,
    DbDataSourceMaster
} from '../../datasources';

import {
    OrgUtility,
} from '../../services';

import {
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository,
    InfrastructureMasterDBRepository
} from '../../repositories';

import {
    scriptBody,
    STATUS_CONNECTED
} from '../../constants/string';
import moment from 'moment';
import { event } from '../../global/constant';
import { GraphService } from '../../services/graph.service';
import { InfraGraphQueryBuilder, OrgGraphQueryBuilder } from '../../services/datagrid/graph-queries';
import { Base64 } from 'js-base64';
import { taskProperty } from '../../models';
import { AWSBindings, KafkaBindings, KafkaProducerHandler, RedisBindings, RedisClientHandler, S3ClientHandler, TipBindings, TipRestAPI } from '../../components';
import { EntityBindings, EntityHandler } from '../../components/entity';
import PromisePool from '@supercharge/promise-pool';


const macAddressArrayProperty: any = {
    type: 'array', items: { type: 'string' }
}

const ipAddressProperty = {
    type: 'string',
}

const durationProperty = {
    type: 'integer',
    minimum: 0
}

const keywordsProperty = {
    type: 'string',
}

const debugProperty: any = {
    ipAddress: ipAddressProperty,
    macAddress: macAddressArrayProperty,
    duration: durationProperty,
    keywords: keywordsProperty
}

export const macProperty: any = {
    name: 'id',
    in: 'path',
    description: 'Client MAC',
    schema: { type: 'string' }
}

export const insertFlag: any = {
    name: 'flag',
    in: 'query',
    description: 'Insert query flag',
    schema: { type: 'boolean' }
}

export class TelemetryInfraUpdateController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('datasources.db_master') private DataSourceMaster: DbDataSourceMaster,
        @inject('services.org-service') private orgUtil: OrgUtility,
        // @inject("services.kafka-producer") private producer: KafkaProducerService,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject(TipBindings.REST_API) private tipService: TipRestAPI,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    async generateUELogsQuery(macAddress: string, mac: string, flag: boolean, infraRes: any): Promise<any> {
        let res: any = {}
        if (flag) {
            const venueId = infraRes.venueId
            const venueRes = await this.DataSource.execute(`select name from "Venue" where venue_id = ${venueId} and is_active = true`)
            const venueName = venueRes.length ? venueRes[0].name : '';
            const orgId = infraRes.orgId
            const infraId = infraRes.infraItemId
            const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
            res.insertQuery = `INSERT into public."userdevice_events" (device_serial, mac, timestamp, userdevice_status, venue_id, venue_name, org_id, infra_id) values ('${macAddress}', '${mac}', '${timestamp}', 'custom', ${venueId}, '${venueName}', ${orgId}, ${infraId})`
        }
        res.pendingQuery = `UPDATE public."userdevice_events"
                                SET s3_status = 'pending'
                                WHERE device_serial = '${macAddress}' and mac = '${mac}' AND (userdevice_status = 'rejected' or userdevice_status = 'custom')`
        res.errorQuery = `UPDATE public."userdevice_events"
                                SET s3_status = NULL
                                WHERE device_serial = '${macAddress}' and mac = '${mac}' AND (userdevice_status = 'rejected' or userdevice_status = 'custom')`
        res.successQuery = `UPDATE public."userdevice_events"
                                SET s3_status = 'completed'
                                WHERE device_serial = '${macAddress}' and mac = '${mac}' AND (userdevice_status = 'rejected' or userdevice_status = 'custom')`
        return res
    }


    async createDebugBody(mac: any, debug: any, macAddress: any) {

        if (!debug.duration) {
            debug.duration = 10;
        }

        if (!debug.ipAddress) {
            debug.ipAddress = "";
        }
        let _macAddress = macAddress

        var body = JSON.parse(JSON.stringify(scriptBody));

        body.serialNumber = macAddress
        macAddress = macAddress.replace(/.{2}/g, '$&:')
        macAddress = macAddress.substring(0, macAddress.length - 1);

        const bucket = process.env.BUCKET || ''

        const presignUrl = await this.s3ClientHandler.getPresignedUrl(bucket, `${process.env.INFRA_FOLDER}/debug-${mac.replace(/:/g, '')}-${_macAddress}.tar.gz`, 'putObject')
        
        var payload = `
            #!/bin/sh
            # Parameter section
            TIMEOUT=${debug.duration}
            COUNT=500
            MACADDRESS=${mac}
            UPLOAD_URL="${presignUrl}"
            WIFI_DEBUG=0

            # Script section - DO NOT EDIT BELOW
            LOCKFILE="/tmp/packet_capture.lock"

            # Use file descriptor 200 as lock
            exec 200>"$LOCKFILE"

            # Try to acquire lock; exit if unable (non-blocking)
            flock -n 200 || {
                echo "Another instance is running. Exiting."
                exit 1
            }

            WORKDIR=$(mktemp -d -p /tmp packet-capture.XXXXXX)
            DEBUG_FILE=$WORKDIR/packet_capture/debug.log
            mkdir -p $WORKDIR/packet_capture
            cd $WORKDIR
            echo "Starting collecting debug information" > $DEBUG_FILE
            echo "Date: $(date)" >> $DEBUG_FILE
            echo "Parameters timeout: $TIMEOUT count: $COUNT Mac: $MACADDRESS" >> $DEBUG_FILE

            if [ "$5" = "--debug-wifi" ]; then
                echo "Debug WiFi mode enabled" >> $DEBUG_FILE
                WIFI_DEBUG=1
            else
                echo "No debug WiFi flag" >> $DEBUG_FILE
            fi

            # Find hostapd interfaces holding sta info
            AP_IFS=$(hostapd_cli -i global interface |grep -ve "Available\\|global" | xargs -n1 sh -c "hostapd_cli -i \\$0 list_sta |grep -qi \\"$MACADDRESS\\" && echo \\$0")
            for AP_IF in $AP_IFS; do
            echo "Client is conencted to $AP_IF" >> $DEBUG_FILE
            hostapd_cli -i $AP_IF sta $MACADDRESS > $WORKDIR/packet_capture/hostapd_cli_sta_$AP_IF.txt
            done

            tcpdump ether host $MACADDRESS -i up -c $COUNT -vvv -w $WORKDIR/packet_capture/capture.pcap &
            TCPDUMP_PID=$!

            if [ $WIFI_DEBUG -eq 1 ]; then
            WIFI_PIDS=""
            for phy in /sys/class/ieee80211/phy*; do
                phy_name=$(basename "$phy")
                phy_name_mon="$phy_name-mon0"
                echo "Creating tmp interface $phy_name_mon" >> $DEBUG_FILE
                iw phy $phy_name interface add $phy_name_mon type monitor
                ifconfig $phy_name_mon up
                tcpdump -i $phy_name_mon ether host $MACADDRESS -w $WORKDIR/packet_capture/wifi.capture.$phy_name.pcap &
                WIFI_PIDS="$WIFI_PIDS $!"
            done

            # When wifi mode then we wait amount of time regardless count
            sleep $TIMEOUT; #workaround for missing timeout command
            kill $TCPDUMP_PID; kill -9 $TCPDUMP_PID >> $DEBUG_FILE;

            for pid in $WIFI_PIDS; do
                kill $pid; kill -9 $pid  >> $DEBUG_FILE
            done
            for phy in /sys/class/ieee80211/phy*; do
                phy_name=$(basename "$phy")
                phy_name_mon="$phy_name-mon0"
                ifconfig $phy_name_mon down
                iw dev $phy_name_mon del
            done
            else
            # When not wifi mode then we can count time. if we reached packet count before timeout we can finish ealier
            elapsed=0
            while [ -d /proc/$TCPDUMP_PID/ ] && [ $elapsed -lt $TIMEOUT ]; do
                sleep 1
                elapsed=$((elapsed + 1))
            done
            kill $TCPDUMP_PID; kill -9 $TCPDUMP_PID >> $DEBUG_FILE;
            echo "Capture command exited after $elapsed seconds" >> $DEBUG_FILE
            fi

            tar -zcf /tmp/packet-capture-script.tar.gz packet_capture ;
            curl -X PUT -T "/tmp/packet-capture-script.tar.gz" "$UPLOAD_URL";
            cd -
            rm -rf $WORKDIR;
            rm -rf /tmp/packet-capture-script.tar.gz
        `
        
        console.log("----------------->", payload);
        body.script = Base64.encode(payload);
        console.log("body is ", body)
        return body;
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true } })
    @put('/infrastructure/{macAddress}/tasks')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
    }
    )
    async updateTask(
        @param({
            name: 'macAddress',
            in: 'path',
            required: true,
            description: 'macAddress',
            schema: { type: 'string' }

        }) macAddress: string,
        @requestBody({
            description: "update infrastructure task",
            content: {
                "application/json": {
                    schema: {
                        title: "UpdateTask",
                        description: "UpdateTask",
                        type: "object",
                        additionalProperties: false,
                        properties: taskProperty
                    },
                },
            },
        })
        task: any
    ): Promise<any | null> {
        try {
            const identId: any = this.currentUser?.identityId;

            this.info(`updateTask: macAddress: ${macAddress} Request body: ${JSON.stringify(task)}`)
            if (Object.keys(task)?.length == 0) {
                this.error(`updateTask: macAddress: ${macAddress} Error: ${ErrorMessage.EMPTY_BODY}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY,
                )
            }
            const infraRes: any = await this.infrastructureRepository.findOne({ where: { isActive: true, macAddress: macAddress } });
            if (!infraRes) {
                this.error(`updateTask: macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }
            let infraTitle: string = 'AP'
            if (infraRes?.infraCategory == 2) {
                infraTitle = 'Switch'
                delete task.validated
                delete task.speedTestResult
            }
            await this.orgUtil.verifyParent(infraRes?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: infraRes?.venueId, sessionId: infraRes?.orgId })
            if (infraRes?.status == 'demo') {
                delete task.initialized
                delete task.validated
            }

            var floorName = null;
            if (task?.floorName) {
                floorName = task.floorName;
                delete task?.floorName;
            }

            var eventPayload = {} as any;
            var eventType;
            eventPayload['user_name'] = this.currentUser.userName;
            eventPayload['email'] = this.currentUser.email;
            eventPayload['identity_id'] = this.currentUser.identityId;
            eventPayload['infra_category_name'] = infraTitle;
            eventPayload['infra_name'] = infraRes?.infraDisplayName;

            if (task?.speedTestResult) {
                var obj = {} as any;
                obj = task.speedTestResult;
                obj['executionTime'] = new Date();
                obj['email'] = this.currentUser.email || null;
                obj['userName'] = this.currentUser.userName || null;

                if (task.ssid) {
                    const res = await this.DataSource.execute(`select rssi, band, channel from "device_realtime_clients_new" where ssid = '${task.ssid}' order by timestamp desc`);
                    this.info(`updateTask: macAddress: ${macAddress} RSSI response: ${JSON.stringify(res)}`);
                    eventPayload['rssi'] = obj['rssi'] = res[0].rssi || null;
                    eventPayload['band'] = obj['band'] = res[0].band || null;
                    eventPayload['channel'] = obj['channel'] = res[0].channel || null;
                }
                task.speedTestResult = obj;
            }

            await this.infrastructureMasterDBRepository.updateById(infraRes?.infraItemId, task);

            if (task?.installed == true) {
                if (floorName != null) { eventPayload['floor_plan_name'] = floorName };
                if (task.room) { eventPayload['room'] = task.room };
                if (task.location) { eventPayload['location'] = task.location };
                let description = ''
                if (infraRes?.installed == false) {
                    if (!task.room && !task.location) {
                        eventType = 14
                        description = `A placement pin was added for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}`
                    } else {
                        eventType = 20
                        description = `A text based placement was added for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}, room: ${task.room}, location: ${task.location}`
                    }
                } else {
                    if (!task.room && !task.location) {
                        eventType = 21
                        description = `A placement pin was updated for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}`
                    } else {
                        eventType = 22
                        description = `A text based placement was updated for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}, room: ${task.room}, location: ${task.location}`
                    }
                }

                var placed_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": macAddress,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": eventType,
                        "venue_id": infraRes?.venueId,
                        "description": description
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId, 
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: placed_event
                        }
                    })}]
                );
            }
            if (task?.photos == true) {
                var photos_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": macAddress,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": 15,
                        "venue_id": infraRes?.venueId,
                        "description": `An installation photo of the ${infraTitle} (${infraRes?.infraDisplayName}) was added`
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId,
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: photos_event
                        }
                    })}]
                );
            }
            if (task?.validated == true) {
                let description1 = `The AP (${infraRes?.infraDisplayName}) was validated`
                if (task?.speedTestResult?.uplink != null && task?.speedTestResult?.downlink != null && task?.speedTestResult?.ping != null) {
                    eventPayload['upload_speed'] = parseFloat(task?.speedTestResult?.uplink.toFixed(2));
                    eventPayload['download_speed'] = parseFloat(task?.speedTestResult?.downlink.toFixed(2));
                    eventPayload['latency'] = task?.speedTestResult?.ping;
                    description1 = `The AP (${infraRes?.infraDisplayName}) was validated: ${parseFloat(task?.speedTestResult?.uplink.toFixed(2))} Mbps up, ${parseFloat(task?.speedTestResult?.downlink.toFixed(2))} Mbps down, ${task?.speedTestResult?.ping} ms latency`
                }
                var validate_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": macAddress,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": 17,
                        "venue_id": infraRes?.venueId,
                        "description": description1
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId,
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: validate_event
                        }
                    })}]
                );
            }
        } catch (e) {
            this.error(`updateTask: macAddress: ${macAddress} Error: `, e)
            Util.throwInternalError(e)
        }
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true } })
    @put('/infra/{id}/tasks')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
    }
    )
    async patchTask(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        infraId: number,
        @requestBody({
            description: "update infrastructure task",
            content: {
                "application/json": {
                    schema: {
                        title: "UpdateTask",
                        description: "UpdateTask",
                        type: "object",
                        additionalProperties: false,
                        properties: taskProperty
                    },
                },
            },
        })
        task: any
    ): Promise<any | null> {
        try {
            const identId: any = this.currentUser?.identityId;

            this.info(`updateTask: infraId: ${infraId} Request body: ${JSON.stringify(task)}`)
            if (Object.keys(task)?.length == 0) {
                this.error(`updateTask: infraId: ${infraId} Error: ${ErrorMessage.EMPTY_BODY}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY,
                )
            }
            const infraRes: any = await this.infrastructureRepository.findOne({ where: { isActive: true, infraItemId: infraId } });
            if (!infraRes) {
                this.error(`updateTask: infraId: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }
            let infraTitle: string = 'AP'
            if (infraRes?.infraCategory == 2) {
                infraTitle = 'Switch'
                delete task.validated
                delete task.speedTestResult
            }
            if (infraRes?.status == 'demo') {
                delete task.initialized
                delete task.validated
                delete task.speedTestResult
                delete task.ssid

            }
            if (infraRes?.status == 'shell') {
                delete task.initialized
                delete task.validated
                delete task.speedTestResult
                delete task.photos
                delete task.ssid
                

            }
   
            
            await this.orgUtil.verifyParent(infraRes?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: infraRes?.venueId, sessionId: infraRes?.orgId })
            

            var floorName = null;
            if (task?.floorName) {
                floorName = task.floorName;
                delete task?.floorName;
            }

            var eventPayload = {} as any;
            var eventType;
            eventPayload['user_name'] = this.currentUser.userName;
            eventPayload['email'] = this.currentUser.email;
            eventPayload['identity_id'] = this.currentUser.identityId;
            eventPayload['infra_category_name'] = infraTitle;
            eventPayload['infra_name'] = infraRes?.infraDisplayName;

            if (task?.speedTestResult) {
                var obj = {} as any;
                obj = task.speedTestResult;
                obj['executionTime'] = new Date();
                obj['email'] = this.currentUser.email || null;
                obj['userName'] = this.currentUser.userName || null;

                if (task.ssid) {
                    const res = await this.DataSource.execute(`select rssi, band, channel from "device_realtime_clients_new" where ssid = '${task.ssid}' order by timestamp desc`);
                    this.info(`updateTask: infraId: ${infraId} RSSI response: ${JSON.stringify(res)}`);
                    eventPayload['rssi'] = obj['rssi'] = res[0].rssi || null;
                    eventPayload['band'] = obj['band'] = res[0].band || null;
                    eventPayload['channel'] = obj['channel'] = res[0].channel || null;
                }
                task.speedTestResult = obj;
            }

            await this.infrastructureMasterDBRepository.updateById(infraRes?.infraItemId, task);

            if (task?.installed == true) {
                if (floorName != null) { eventPayload['floor_plan_name'] = floorName };
                if (task.room) { eventPayload['room'] = task.room };
                if (task.location) { eventPayload['location'] = task.location };
                let description = ''
                if (infraRes?.installed == false) {
                    if (!task.room && !task.location) {
                        eventType = 14
                        description = `A placement pin was added for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}`
                    } else {
                        eventType = 20
                        description = `A text based placement was added for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}, room: ${task.room}, location: ${task.location}`
                    }
                } else {
                    if (!task.room && !task.location) {
                        eventType = 21
                        description = `A placement pin was updated for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}`
                    } else {
                        eventType = 22
                        description = `A text based placement was updated for the ${infraTitle} (${infraRes?.infraDisplayName}) to ${floorName != null ? `${floorName}` : `the floorplan`}, room: ${task.room}, location: ${task.location}`
                    }
                }

                var placed_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": infraRes?.macAddress,
                        "infra_id": infraRes?.infraItemId,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": eventType,
                        "venue_id": infraRes?.venueId,
                        "description": description
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId, 
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: placed_event
                        }
                    })}]
                );
            }
            if (task?.photos == true) {
                var photos_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": infraRes?.macAddress,
                        "infra_id": infraRes?.infraItemId,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": 15,
                        "venue_id": infraRes?.venueId,
                        "description": `An installation photo of the ${infraTitle} (${infraRes?.infraDisplayName}) was added`
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId,
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: photos_event
                        }
                    })}]
                );
            }
            if (task?.validated == true) {
                let description1 = `The AP (${infraRes?.infraDisplayName}) was validated`
                if (task?.speedTestResult?.uplink != null && task?.speedTestResult?.downlink != null && task?.speedTestResult?.ping != null) {
                    eventPayload['upload_speed'] = parseFloat(task?.speedTestResult?.uplink.toFixed(2));
                    eventPayload['download_speed'] = parseFloat(task?.speedTestResult?.downlink.toFixed(2));
                    eventPayload['latency'] = task?.speedTestResult?.ping;
                    description1 = `The AP (${infraRes?.infraDisplayName}) was validated: ${parseFloat(task?.speedTestResult?.uplink.toFixed(2))} Mbps up, ${parseFloat(task?.speedTestResult?.downlink.toFixed(2))} Mbps down, ${task?.speedTestResult?.ping} ms latency`
                }
                var validate_event: event = {
                    "system": {},
                    "payload": {
                        "payload": eventPayload,
                        "serial": infraRes?.macAddress,
                        "infra_id": infraRes?.infraItemId,
                        "timestamp": Math.floor(Date.now() / 1000),
                        "type": 17,
                        "venue_id": infraRes?.venueId,
                        "description": description1
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    identId,
                    [{value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.EVENT_QUEUE,
                            data: validate_event
                        }
                    })}]
                );
            }
        } catch (e) {
            this.error(`patchTask: infraId: ${infraId} Error: `, e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @tags("APIs")
    @put('/venues/{id}/tasks', {
        summary: "Update bulk tasks for infrastructures in a venue",
        description: "Updates tasks for multiple infrastructures within a specified venue. The API validates all infrastructures upfront to ensure they belong to the venue or its children. If any infrastructure fails validation, no updates are performed. Tasks are processed in parallel for optimal performance.",
        responses: {
            '200': {
                description: 'Bulk task update completed',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                success: {
                                    type: 'array',
                                    items: { type: 'number' },
                                    description: 'Array of infrastructure IDs that were successfully updated',
                                    example: [123, 456, 789]
                                },
                                failed: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: {
                                            infraItemId: {
                                                type: 'number',
                                                description: 'Infrastructure ID that failed to update',
                                                example: 101
                                            },
                                            error: {
                                                type: 'string',
                                                description: 'Error message describing the failure',
                                                example: 'Infrastructure not found'
                                            }
                                        }
                                    },
                                    description: 'Array of infrastructures that failed to update with error details',
                                    example: []
                                }
                            }
                        }
                    }
                }
            }
        }
    })
    async updateBulkTasks(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        }) venueId: number,
        @requestBody({
            description: "Update bulk infrastructure tasks",
            content: {
                "application/json": {
                    schema: {
                        title: "BulkUpdateTasks",
                        description: "Array of infrastructure tasks to update",
                        type: "array",
                        items: {
                            type: "object",
                            required: ["infraItemId"],
                            properties: {
                                infraItemId: { type: "number" },
                                ...taskProperty
                            }
                        },
                        maxItems: 100
                    },
                },
            },
        }) tasks: Array<any>

    ): Promise<any | null> {
        try {
            const identId: any = this.currentUser?.identityId;
        
            this.info(`updateBulkTasks: venueId: ${venueId} Request body: ${JSON.stringify(tasks)}`);
            
            if (!tasks || tasks.length === 0) {
                this.error(`updateBulkTasks: venueId: ${venueId} Error: ${ErrorMessage.EMPTY_BODY}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY,
                );
            }

            // Verify venue exists
            const venueRes: any = await this.venueRepository.findOne({ 
                where: { venueId: venueId, isActive: true } 
            });
            
            if (!venueRes) {
                this.error(`updateBulkTasks: venueId: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                );
            }

            await this.orgUtil.verifyParent(venueRes?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: venueRes?.orgId });

            // Prepare venue array for validation
            let venueArray = venueRes?.children || [];
            venueArray.push(venueId);

            const infraItemIds = tasks.map(task => task.infraItemId);
            const allInfras = await this.infrastructureRepository.find({
                where: {
                    isActive: true,
                    infraItemId: { inq: infraItemIds }
                }
            });

            const successResults: number[] = [];
            const failedResults: Array<{ infraItemId: number, error: string }> = [];

            // Create a map of found infrastructures for quick lookup
            const infraMap = new Map(allInfras.map(infra => [infra.infraItemId, infra]));

            // Check for missing infrastructures and add to failed list
            const foundIds = allInfras.map(infra => infra.infraItemId);
            const missingIds = infraItemIds.filter(id => !foundIds.includes(id));
            
            if (missingIds.length > 0) {
                this.error(`updateBulkTasks: venueId: ${venueId} Infrastructure(s) not found: ${missingIds.join(', ')}`);
                missingIds.forEach(id => {
                    failedResults.push({
                        infraItemId: id,
                        error: 'Infrastructure not found'
                    });
                });
            }

            // Check for infrastructures that don't belong to the venue or its children
            const invalidInfras = allInfras.filter((infra): infra is typeof infra & { infraItemId: number } => 
                typeof infra.infraItemId === 'number' && !venueArray.includes(infra.venueId)
            );

            if (invalidInfras.length > 0) {
                const invalidIds = invalidInfras.map(infra => `${infra.infraItemId} (venueId: ${infra.venueId})`);
                this.error(`updateBulkTasks: venueId: ${venueId} Infrastructures do not belong to venue or its children: ${invalidIds.join(', ')}`);
                
                invalidInfras.forEach(infra => {
                    failedResults.push({
                        infraItemId: infra.infraItemId,
                        error: `Infrastructure does not belong to the specified venue or its children (belongs to venueId: ${infra.venueId})`
                    });
                    // Remove from infraMap to prevent processing
                    infraMap.delete(infra.infraItemId);
                });
            }

            // Filter tasks to only process valid infrastructures
            const validTasks = tasks.filter(task => infraMap.has(task.infraItemId));

            // Process only valid tasks in parallel with concurrency limit
            if (validTasks.length > 0) {
                await PromisePool
                    .withConcurrency(Math.min(20, validTasks.length))
                    .for(validTasks)
                    .process(async (taskItem) => {
                        try {
                            const { infraItemId, ...taskData } = taskItem;

                            await this.patchTask(infraItemId, taskData);
                            successResults.push(infraItemId);

                        } catch (error: any) {
                            this.error(`updateBulkTasks: infraItemId: ${taskItem.infraItemId} Error: `, error);
                            failedResults.push({
                                infraItemId: taskItem.infraItemId,
                                error: error.message || "Unknown error occurred"
                            });
                        }
                    });
            }

            return {
                success: successResults,
                failed: failedResults
            };

        } catch (error) {
            this.error(`updateBulkTasks: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW] } })
    @put('/alert')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
    }
    )
    async putOrgNotifications(
        @requestBody() body: any,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean'}
          })
          children: boolean,
    ): Promise<any | null> {
        try {
            this.debug(`Put Alerts | Request Body: ${JSON.stringify(body)}`)
            let acknowledgeAll: boolean = body?.acknowledgeAll || false
            let idArray = body?.id || []
            children = children ?? true
            let excludedIds = body?.excludedId || []

            if ((!idArray.length || !Array.isArray(idArray)) && !acknowledgeAll) {
                this.error(`Acknowledge Notifications: Array is empty or Ids are not in array`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.REQUIRED_PARAMETERS,
                    ErrorCode.REQUIRED_PARAMETERS,
                )
            }

            // Check if all the Ids passed is numeric
            idArray.map((ele: any) => {
                if (typeof ele !== 'number') {
                    this.error(`Acknowledge Notifications: Ids passed are not numeric`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRED_PARAMETERS,
                        ErrorCode.REQUIRED_PARAMETERS,
                    )
                }
            })

            // Check if all the Excluded Ids passed is numeric
            excludedIds.map((ele: any) => {
                if (typeof ele !== 'number') {
                    this.error(`Acknowledge Notifications Excluded Ids: Ids passed are not numeric`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRED_PARAMETERS,
                        ErrorCode.REQUIRED_PARAMETERS,
                    )
                }
            })

            let whereClauseSet:Set<string> = new Set([`alert_status = 'open'`])
            let orgId = this.currentUser.sessionId
            if(children) {
                let query = `select array_append(children, org_id) as "orgId" from "Organization" where org_id = ${orgId} and is_active = true`
                let orgIds = await this.DataSource.execute(query)
                orgIds = orgIds[0].orgId.join(',')
                whereClauseSet.add(`org_id in (${orgIds})`)                
            } else {
                whereClauseSet.add(`org_id = ${orgId}`)                    
            }
            
            let ids = idArray.join(',')
            if(acknowledgeAll && excludedIds.length) 
                whereClauseSet.add(`id not in (${excludedIds.join(',')})`)
            if(!acknowledgeAll && ids)
                whereClauseSet.add(`id in (${ids})`)

            let whereClause = whereClauseSet.size > 0 ? `where ${Array.from(whereClauseSet).join(' and \n')}` : ''
            const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
            let putNotificationQuery = `
            with update_rows as (
                update "alerts" 
                set alert_status = 'acknowledge' , auth0_id = '${this.currentUser.auth0IdentityId || 'null'}', updated_at = '${timestamp}' ${whereClause} 
                returning *
            )
            insert into "closed_alerts" select * FROM update_rows returning id
            `

            let res = await this.DataSourceMaster.execute(putNotificationQuery)
            if(res?.length > 0)
                this.debug(`Put Alerts | Acknowledged Alerts: ${res.map((ele: any) => ele.id).join(',')}`)
            else
                this.debug(`Put Alerts | No Alerts Acknowledged`)
            
            return { "message": "Notifications acknowledged successfully" }

        } catch (e) {
            this.error(`Notification Ids: ${body?.id} Error: `, e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.MANAGE], checkForVenue: true } })
    @put('/userdevice/{mac}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'Userdevice',
                    description: 'Userdevice details for a MAC',
                    type: 'object',
                },
            }
        }
    })
    async putUserDeviceData(
        @param.path.string('mac', { description: 'MAC of userdevice that needs to be updated' }) mac: string,
        @param.query.number('org_id', { required: true, description: 'ID of organization' }) org_id: number,
        @param.query.string('client_name', { description: 'Userdevice name that needs to be updated', required: true, schema: { type: 'string', maxLength: 64}}) client_name: string
    ): Promise<any | null> {
        try {
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            this.info(` Request Payload | MAC_Address: ${mac} org_id: ${org_id} client_name: ${client_name}`)

            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`MAC:  ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            // Validating if organization exists for request id
            const org_details = await this.organizationRepository.findOne({
                where: { orgId: org_id, isActive: true },
            });
            this.debug(` orgID: ${org_id} Org Details: ${JSON.stringify(org_details)} `)
            if (org_details == null) {
                this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(org_id);
            this.debug(` orgID: ${org_id} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)
            client_name = client_name.replace("'", "`")

            // Get MAC Address venue_id
            const venueIdQuery = `select venue_id::integer from device_realtime_clients_new where mac = '${mac}'`
            const venueIdQueryRes = await this.DataSource.execute(venueIdQuery)
            const venue_id = venueIdQueryRes[0]?.venue_id

            // Check for Venue Permissions
            // Gathering allowed venue list
            if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    if (!permittedVenues.includes(venue_id)) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.UE_NICKNAME_PERMISSION,
                            ErrorCode.UE_NICKNAME_PERMISSION
                        )
                    }
                } else {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.UE_NICKNAME_PERMISSION,
                        ErrorCode.UE_NICKNAME_PERMISSION
                    )
                }
            } // Gather restricted venue list
            else if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == true) {
                let restrictedVenues: any = []
                let customVenues = this.currentUser.venues
                customVenues?.map((ele: any) => {
                    if (ele.permissions.length && (ele.permissions.includes('0:device') || ele.permissions.includes('1:device') && !ele.permissions.includes('4:device'))) {
                        restrictedVenues.push(ele.venueId)
                    }
                })
                if (restrictedVenues.length) {
                    if (restrictedVenues.includes(venue_id)) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.UE_NICKNAME_PERMISSION,
                            ErrorCode.UE_NICKNAME_PERMISSION
                        )
                    }
                }
            }

            const mac_edit_query = `insert into public."userdevice_lookup" (mac, client_name, org_id) values ($1,$2,$3) 
                ON CONFLICT (mac, org_id) DO UPDATE
                SET client_name = EXCLUDED.client_name
                returning *`
            
            console.log("query is ", mac_edit_query)
            return await this.DataSourceMaster.execute(mac_edit_query,[mac,client_name,org_id])
        }
        catch (e) {
            console.log('Error', e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.DEVICE.MANAGE], checkForVenue: true } })
    @post("/userdevice/ue-debug/{id}")
    @tags("APIs")
    @response(200, {
        description: "Execute commands on AP",
        content: {
            "application/json": {
                schema: {
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        message: {
                            type: "string",
                            default: "Success",
                        },
                        status: {
                            type: "string",
                            default: "completed",
                        },
                    },
                },
            },
        },
    })
    async debugInfrastructure(
        @param(macProperty) id: string,
        @param(insertFlag) flag: boolean,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        properties: Util._objectWithoutProperties(debugProperty, []),
                    },
                },
            },
        })
        debug: any

    ) {
        try {
            const identId = this.currentUser.identityId!;
            let serialArray = debug?.macAddress || [];
            let orgId = this.currentUser.sessionId
            this.info(
                `Params => Mac Address: ${id} and Body => ${JSON.stringify(debug)}`
            );

            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");

            // Validating MAC address
            if (!re.test(id.toLowerCase())) {
                this.error(`MAC:  ${id} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            const backprocess = async () => {
                const process = async (macAddress: string) => {
                    try {
                        const response = await this.infrastructureRepository.findOne({
                            where: { macAddress: macAddress, isActive: true }
                        });
                        if (!response) {
                            this.error(
                                `Error: Infrastructure ${macAddress} does not exist`
                            );

                            let body: any = {
                                id: identId,
                                message: {
                                    category: "UE_DEBUG",
                                    data: {
                                        status: "error",
                                        mac: id,
                                        macAddress: macAddress,
                                        orgId: orgId,
                                        message: ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                                    }
                                }
                            }
                            this.producer.send(
                                KAFKA.TOPIC.SEND_EVENT,
                                identId,
                                [{value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.UE_DEBUG,
                                        data: body
                                    }
                                })}]
                            );
                        }
                        this.debug(
                            `infraRepo FindOne response: ${JSON.stringify(
                                response
                            )}`
                        );
                        if (response?.status != 'connected') {
                            this.error(
                                `Error: Debug cannot be performed on offline infrastructure`
                            );

                            let body: any = {
                                id: identId,
                                message: {
                                    category: "UE_DEBUG",
                                    data: {
                                        status: "error",
                                        mac: id,
                                        macAddress: macAddress,
                                        orgId: orgId,
                                        message: ErrorMessage.INFRASTRUCTURE_OFFLINE
                                    }
                                }
                            }
                            this.producer.send(
                                KAFKA.TOPIC.SEND_EVENT,
                                identId,
                                [{value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.UE_DEBUG,
                                        data: body
                                    }
                                })}]
                            );
                        }
                        await this.orgUtil.verifyParent(response?.orgId!);
                        

                        try {
                            this.orgUtil.verifyVenueLevel({ venueId: response?.venueId, sessionId: orgId });
                        } catch (e) {
                            this.error(
                                `Error: Invalid access of Venue`
                            );

                            let body: any = {
                                id: identId,
                                message: {
                                    category: "UE_DEBUG",
                                    data: {
                                        status: "error",
                                        mac: id,
                                        macAddress: macAddress,
                                        orgId: orgId,
                                        message: ErrorMessage.NOT_AUTHORIZED
                                    }
                                }
                            }
                            this.producer.send(
                                KAFKA.TOPIC.SEND_EVENT,
                                identId,
                                [{value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.UE_DEBUG,
                                        data: body
                                    }
                                })}]
                            );
                        }

                        const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});

                        const { insertQuery, pendingQuery, errorQuery, successQuery } = await this.generateUELogsQuery(macAddress, id, flag,response)
                        if (flag) {
                            const res = await this.DataSourceMaster.execute(insertQuery)
                            this.debug(`Insert query: macAddress: ${macAddress} mac: ${id}`)
                        }

                        
                        var scriptBody = await this.createDebugBody(id, debug, response?.macAddress);

                        this.debug(
                            `Script Payload: ${JSON.stringify(
                                scriptBody
                            )}`
                        );

                        let responseVar = await this.DataSourceMaster.execute(pendingQuery)
                        this.debug(`macAddress: ${macAddress} mac: ${id} s3_status: ${JSON.stringify(responseVar)}`)

                        var payload:any = {
                            macAddress: response?.macAddress,
                            siteId: venueData?.siteId,
                            script: scriptBody,
                            infraItemId: response?.infraItemId,
                            email: this.currentUser?.email,
                            userName: this.currentUser?.userName,
                            identityId: identId,
                            createdAt: new Date().toISOString(),
                            completedAt: new Date().toISOString(),
                            executedAt: new Date().toISOString(),
                            orgId: response?.orgId,
                            venueId: response?.venueId
                        }

                        let options = {
                            ignoreFirstSuccessResponse: true
                        }

                        let scriptResponse = await this.entityHandler.executeTrigger(payload, options);

                        if(scriptResponse.data){
                            this.debug(`Script response: ${JSON.stringify(scriptResponse?.data)}`);
                        } else {
                            this.error(`Error: `, scriptResponse.error);
                        }

                        if (scriptResponse.error) {
                            let responseVar = await this.DataSourceMaster.execute(errorQuery)
                            this.debug(`macAddress: ${macAddress} mac: ${id} s3_status: ${JSON.stringify(responseVar)}`)

                            this.error(`Error: `, scriptResponse.error);
                            let cerr = Util.getTipGTWError(scriptResponse.error)
                            let body: any = {
                                id: identId,
                                message: {
                                    category: "UE_DEBUG",
                                    data: {
                                        status: "error",
                                        mac: id,
                                        macAddress: macAddress,
                                        orgId: orgId,
                                        message: cerr.message
                                    }
                                }
                            }
                            this.producer.send(
                                KAFKA.TOPIC.SEND_EVENT,
                                identId,
                                [{value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.UE_DEBUG,
                                        data: body
                                    }
                                })}]
                            );

                        } else {
                            if (scriptResponse?.data?.results?.status?.result == "pending") {
                                let body: any = {
                                    id: identId,
                                    message: {
                                        category: "UE_DEBUG",
                                        data: {
                                            status: "pending",
                                            mac: id,
                                            orgId: orgId,
                                            macAddress: macAddress
                                        }
                                    }
                                }
                                this.producer.send(
                                    KAFKA.TOPIC.SEND_EVENT,
                                    identId,
                                    [{value: JSON.stringify({
                                        id: identId,
                                        message: {
                                            category: KAFKA.CATEGORY.UE_DEBUG,
                                            data: body
                                        }
                                    })}]
                                );
                            }
                            else {
                                let body: any = {
                                    id: identId,
                                    message: {
                                        category: "UE_DEBUG",
                                        data: {
                                            status: "completed",
                                            mac: id,
                                            orgId: orgId,
                                            macAddress: macAddress
                                        }
                                    }
                                }
                                this.producer.send(
                                    KAFKA.TOPIC.SEND_EVENT,
                                    identId,
                                    [{value: JSON.stringify({
                                        id: identId,
                                        message: {
                                            category: KAFKA.CATEGORY.UE_DEBUG,
                                            data: body
                                        }
                                    })}]
                                );
                                let responseVar = await this.DataSourceMaster.execute(successQuery)
                                this.debug(`macAddress: ${macAddress} mac: ${id} s3_status: ${JSON.stringify(responseVar)}`)

                                return scriptResponse?.data?.results?.status
                            }

                        }
                    } catch (e) {
                        this.error(`Error: UE-Debug | `, e);
                        // throw e
                    }
                }

                const res = await Promise.all(serialArray.map((ele: string) => process(ele)))
            }
            backprocess()
            return { "message": "In Progress" }


        }
        catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }

    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.MANAGE] } })
    @post('/userdevice/{mac}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'Userdevice',
                    description: 'Userdevice details for a MAC',
                    type: 'array',
                    items: {
                        type: 'object',
                        properties: {
                            ingestion_timestamp: { type: 'string' },
                            org_id: { type: 'number' },
                            mac: { type: 'string' },
                            client_name: { type: 'string' }
                        }
                    }
                },
            }
        },
    })
    async postUserDeviceData(
        @param.path.string('mac', { description: 'MAC of userdevice that needs to be stored' }) mac: string,
        @param.query.number('org_id', { required: true, description: 'ID of organization' }) org_id: number,
        @param.query.string('client_name', { required: true, description: 'Userdevice name that needs to be stored' }) client_name: string
    ): Promise<any | null> {
        try {
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            this.info(` Request Payload | MAC_Address: ${mac} org_id: ${org_id} client_name: ${client_name}`)

            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`MAC:  ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            // check if record already exists
            const isRecordExists = await this.DataSourceMaster.execute(`select cast(count(*) AS INT) from public."userdevice_lookup" where mac = '${mac}' and org_id = ${org_id}`)
            if (isRecordExists[0].count > 0) {
                this.debug(`MAC already exists.`)
                Util.throwCustomError(
                    409,
                    ErrorMessage.MAC_EXISTS,
                    ErrorCode.MAC_EXISTS,
                )
            }

            // Validating if organization exists for request id
            const org_details = await this.organizationRepository.findOne({
                where: { orgId: org_id, isActive: true },
            });
            this.debug(` orgID: ${org_id} Org Details: ${JSON.stringify(org_details)} `)
            if (org_details == null) {
                this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(org_id);
            this.debug(` orgID: ${org_id} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            let mac_entry_query = `insert into public."userdevice_lookup" (mac, client_name, org_id) values ('${mac}','${client_name}', ${org_id}) returning *`
            let userDeviceResponse = await this.DataSourceMaster.execute(mac_entry_query)
            return userDeviceResponse
        }
        catch (e) {
            console.log('Error', e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.MANAGE], checkForVenue: true } })
    @del('/userdevice/{mac}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'Userdevice',
                    description: 'Userdevice deletion',
                    type: 'object',
                },
            }
        }
    })
    async delUserDeviceData(
        @param.path.string('mac', { description: 'MAC of userdevice that needs to be deleted' }) mac: string,
        @param.query.number('org_id', { required: true, description: 'ID of organization' }) org_id: number,
    ): Promise<any | null> {
        try {
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            this.info(` Request Payload | MAC_Address: ${mac} org_id: ${org_id}`)

            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`MAC:  ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            // Validating if organization exists for request id
            const org_details = await this.organizationRepository.findOne({
                where: { orgId: org_id, isActive: true },
            });
            this.debug(` orgID: ${org_id} Org Details: ${JSON.stringify(org_details)} `)
            if (org_details == null) {
                this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(org_id);
            this.debug(` orgID: ${org_id} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            // Get MAC Address venue_id
            const venueIdQuery = `select venue_id::integer from device_realtime_clients_new where mac = '${mac}'`
            const venueIdQueryRes = await this.DataSource.execute(venueIdQuery)
            const venue_id = venueIdQueryRes[0]?.venue_id
            this.debug(` venueId: ${venue_id} venueIdQuery Result: ${JSON.stringify(venueIdQueryRes)}`)

            // Check for Venue Permissions
            // Gathering allowed venue list
            if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    if (!permittedVenues.includes(venue_id)) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.UE_NICKNAME_PERMISSION,
                            ErrorCode.UE_NICKNAME_PERMISSION
                        )
                    }
                } else {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.UE_NICKNAME_PERMISSION,
                        ErrorCode.UE_NICKNAME_PERMISSION
                    )
                }
            } // Gather restricted venue list
            else if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == true) {
                let restrictedVenues: any = []
                let customVenues = this.currentUser.venues
                customVenues?.map((ele: any) => {
                    if (ele.permissions.length && (ele.permissions.includes('0:device') || ele.permissions.includes('1:device') && !ele.permissions.includes('4:device'))) {
                        restrictedVenues.push(ele.venueId)
                    }
                })
                if (restrictedVenues.length) {
                    if (restrictedVenues.includes(venue_id)) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.UE_NICKNAME_PERMISSION,
                            ErrorCode.UE_NICKNAME_PERMISSION
                        )
                    }
                }
            }

            let mac_entry_query = `delete from public."userdevice_lookup" where mac = '${mac}' and org_id = ${org_id}`
            let userDeviceResponse = await this.DataSourceMaster.execute(mac_entry_query)
            // if(userDeviceResponse.count == 0) {
            //     this.error(`MAC:  ${mac} Error: ${ErrorMessage.MAC_NOT_FOUND}}`)
            //     Util.throwCustomError(
            //         400,
            //         ErrorMessage.MAC_NOT_FOUND,
            //         ErrorCode.MAC_NOT_FOUND
            //     )
            // }
            return userDeviceResponse

        }
        catch (e) {
            console.log('Error', e)
            Util.throwInternalError(e)
        }
    }
}
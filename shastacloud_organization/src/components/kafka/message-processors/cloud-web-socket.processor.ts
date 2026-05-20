import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { SocketMessageHandler } from "../../../services";
import { ServiceBindings } from "../../../keys";
import { repository } from "@loopback/repository";
import { ReaderUserRepository, UserRepository } from "../../../repositories";
import { APIClient, APIClientBindings } from "../../api-client";
import { CacheBindings, OrgCache } from "../../cache";
import { RoleCache } from "../../cache/services/role-cache.service";

/**
 * This class is responsible for processing Kafka messages related to cloud WebSocket.
 * It receives messages from different microservices and sends them to WebUI via WebSocket.
 */
@injectable({ scope: BindingScope.SINGLETON, })
@kafka.consumerOption({
    topics: [
        KAFKA.TOPIC.CLOUD_WEB_SOCKET,
        //KAFKA.TOPIC.CLOUD_SDK_AP_EVENT,
        KAFKA.TOPIC.INFRA_STATUS_TOPIC,
        KAFKA.TOPIC.CLOUD_UE_EVENT_QUEUE_TOPIC
    ],
    config: { groupId: 'cloud-websocket' },
    fromBeginning: false,
    useRandomGroupId: true,
})
export class CloudWebSocketProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(ReaderUserRepository)
        private readerUserRepository: ReaderUserRepository,
        @inject(ServiceBindings.SOCKET_MESSAGE_HANDLER)
        private socketMessageHandler: SocketMessageHandler,
        @inject(APIClientBindings.CLIENT) public apiClient: APIClient,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(CacheBindings.ROLE_CACHE)
        private roleCache: RoleCache,

    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes a Kafka message and performs the necessary actions.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                if (topic == KAFKA.TOPIC.CLOUD_WEB_SOCKET)
                    this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                switch (topic) {
                    case KAFKA.TOPIC.CLOUD_UE_EVENT_QUEUE_TOPIC:
                        if((raw_data as any)?.isSwitchPayload){
                            this.broadcastUEFromSwitchStatePayload(raw_data)
                        }else{
                            this.broadcastUEFromAPStatePayload(raw_data)
                        }
                        break

                    case KAFKA.TOPIC.INFRA_STATUS_TOPIC:
                        if (category == KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE && data?.newStatus != data?.oldStatus) {
                            await this.broadcastAPStatus(data)
                        }
                        break
                    case KAFKA.TOPIC.CLOUD_WEB_SOCKET:
                        const socketMessage: SocketMessage = data;

                        switch (category) {
                            case KAFKA.CATEGORY.CLOUD_WEB_SOCKET:
                                this.socketMessageHandler.notifyByIdentityId(socketMessage?.id, socketMessage?.message)
                                break;
                            case KAFKA.CATEGORY.PDF_REPORT:
                                this.socketMessageHandler.notifyByIdentityId(socketMessage?.id, socketMessage?.message)
                                break;
                            case KAFKA.CATEGORY.MAINTENANCE_MODE:
                                const res = await this.readerUserRepository.execute(`select array_agg(identity_id) as identity_list from "Identity" where is_active = true`)
                                this.socketMessageHandler.notifyByIdentityId(res[0].identity_list || [], socketMessage.message)
                                break;
                            case KAFKA.CATEGORY.FIRMWARE_UPGRADE:
                                if (socketMessage?.message?.category == 'FW_UPGRADE_EMAIL_CREATE' ||
                                    socketMessage?.message?.category == 'FW_UPGRADE_EMAIL_RESCHEDULE' ||
                                    socketMessage?.message?.category == 'FW_UPGRADE_EMAIL_COMPLETE') {
                                    this.socketMessageHandler.notifyByIdentityIdwithActiveOrg(socketMessage?.id, socketMessage?.message?.data?.orgId as number || 0, socketMessage?.message)
                                } else if (socketMessage?.message?.category == 'FW_UPGRADE_ALL' || socketMessage?.message?.category == 'FW_UPGRADE_VENUE') {
                                    this.socketMessageHandler.notifyByorgId(socketMessage?.message?.data?.orgId, socketMessage.message)
                                } else {
                                    const orgInfo = await this.orgCache.get(socketMessage?.message?.data?.orgId);
                                    const fwNotifyTags = ['admin', 'read_only', 'firmware'];

                                    const platformRoles = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.SHASTA.ID);
                                    const platformRoleIds = platformRoles.filter(r => r.tags?.some(t => fwNotifyTags.includes(t))).map(r => r.roleId).filter((id): id is number => id != null);

                                    const params: number[] = [];
                                    const conditions: string[] = [];

                                    if (platformRoleIds.length) {
                                        const placeholders = platformRoleIds.map((_, i) => `$${params.length + i + 1}`).join(',');
                                        params.push(...platformRoleIds);
                                        conditions.push(`role_id in (${placeholders})`);
                                    }

                                    if (orgInfo?.topMspId) {
                                        const mspAdminRoles = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID, { tag: 'admin' });
                                        const mspAdminRoleIds = mspAdminRoles.map(r => r.roleId).filter((id): id is number => id != null);
                                        if (mspAdminRoleIds.length) {
                                            const placeholders = mspAdminRoleIds.map((_, i) => `$${params.length + i + 1}`).join(',');
                                            params.push(...mspAdminRoleIds);
                                            const orgParam = `$${params.length + 1}`;
                                            params.push(orgInfo?.topMspId);
                                            conditions.push(`(role_id in (${placeholders}) and org_id = ${orgParam})`);
                                        }
                                    }

                                    if (!conditions.length) {
                                        this.socketMessageHandler.notifyByIdentityId([], socketMessage.message);
                                        break;
                                    }

                                    const res = await this.readerUserRepository.execute(
                                        `select array_agg(distinct identity_id) as identity_list from "IdentityRolewithOrg" where ${conditions.join(' or ')}`,
                                        params
                                    );
                                    this.socketMessageHandler.notifyByIdentityId(res[0].identity_list || [], socketMessage.message)
                                }
                                break;
                            case KAFKA.CATEGORY.ALARM_NOTIFICATION:
                                this.socketMessageHandler.notifyByorgId(socketMessage?.message?.data?.orgId, socketMessage?.message);
                                break;
                            case KAFKA.CATEGORY.SUPPORT_REPLY:
                                this.socketMessageHandler.notifyByorgId(socketMessage?.message?.data?.orgId, socketMessage?.message);
                                break;
                            case KAFKA.CATEGORY.DEVICE_BOOT_UP:
                                await this.broadcastBootStatus(socketMessage)
                                break;
                            case KAFKA.CATEGORY.UE_DEBUG:
                                this.socketMessageHandler.notifyByIdentityIdwithActiveOrg(socketMessage?.id, socketMessage?.message?.data?.orgId as number || 0, socketMessage?.message)
                                break;
                            case KAFKA.CATEGORY.UE_REALTIME_EVENT:
                                await this.broadcastUEAsRealtimev2(data);
                            case KAFKA.CATEGORY.SWITCH_EVENT:
                                await this.broadcastSwitchEvent(data);
                            case KAFKA.CATEGORY.INFRASTRUCTURE_EVENT:
                                await this.broadcastInfrastructureEvent(data);
                            break;
                            default:
                        }
                        break
                    default:
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
    async broadcastSwitchEvent(payload: SocketPayload): Promise<void> {
        try {
            const orgId = payload?.data?.orgId
            const parent_orgs = await this.orgCache.getParentwithSelf(orgId)
            for (const pId of parent_orgs) {
                this.socketMessageHandler.notifyByorgId(pId, {category: KAFKA.CATEGORY.SWITCH_EVENT, data: payload})
            }
        } catch (e) {
            this.error(`broadcastSwitchEvent: Error: `,e);
        }
    }
    async broadcastInfrastructureEvent(payload: SocketPayload): Promise<void> {
        try {
            const orgId = payload?.data?.orgId
            const parent_orgs = await this.orgCache.getParentwithSelf(orgId)
            for (const pId of parent_orgs) {
                this.socketMessageHandler.notifyByorgId(pId, {category: KAFKA.CATEGORY.INFRASTRUCTURE_EVENT, data: payload})
           }
        } catch (e) {
            this.error(`broadcastInfrastructureEvent: Error: `,e);
        }
    }
    async broadcastUEAsRealtimev2(payload: SocketPayload): Promise<void> {
        try {

            const data = payload?.data;
            const orgId = data?.orgId
            if (payload?.category == 'DEVICE_CONNECT') {
                let clientNamedata = {};
                let clientMac = data?.clientMac
                if (clientMac) {
                    const res = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/client/${clientMac}?orgId=${orgId}`, requestTimeoutMS: 3000});
                    if (res?.data) {
                        clientNamedata = res?.data;
                    }
                }
                payload = {
                    category: "DEVICE_CONNECT",
                    data: {
                         ...data,
                         ...clientNamedata
                    }
                }
            }
            this.socketMessageHandler.notifyByorgId(orgId, payload)

        } catch (e) {
            this.error(`broadcastUE: Error: `,e);
        }
    }


    async broadcastUEFromSwitchStatePayload(payload: any): Promise<void> {
        try {
            const isSwitchPayload = payload?.isSwitchPayload || false

            if(!isSwitchPayload){
                return;
            }
         
            const type = payload?.type
            let infraCategoryPayload = {} as any
            infraCategoryPayload = { "infraCategory": 2, clientType: 'wired' }
            payload = payload?.payload || [];
            if (type == 'client.leave.pipeline') {
                if (payload && Array.isArray(payload) && payload?.length) {
                    payload.forEach((item: any) => {
                        try {
                            if (item?.org_id && item?.org_id != null &&
                                item?.values && Array.isArray(item?.values) && item?.values?.length) {
                                const orgId = parseInt(item?.org_id)
                                const values = item?.values?.map((it: any) => {
                                    return {
                                        "macAddress": it?.device_serial,
                                        "venueId": it?.venue_id,
                                        "orgId": it?.org_id,
                                        "timestamp": it?.timestamp,
                                        "infraId": it?.infra_id,
                                        "clientMac": it?.mac,
                                        "clientType": it?.client_type,
                                        "vlan": it?.vlan,
                                        "port": it?.port,
                                        "band": it?.band,
                                        "channel": it?.channel,
                                        "ssid": it?.ssid,
                                        "networkId": it?.network_id,

                                        "rssi": it?.rssi,
                                        ...infraCategoryPayload
                                    }
                                })

                                this.socketMessageHandler.notifyByorgId(orgId,
                                    {
                                        category: "DEVICE_DISCONNECT_LIST",
                                        data: values
                                    })
                            }
                        } catch (e) {
                            this.error(`broadcastUEFromSwitchStatePayload: [${item?.org_id}] Error:`,e);
                        }
                    })
                }

                return

            } else if (type == 'client.join.pipeline') {
                if (payload && Array.isArray(payload) && payload?.length) {
                    payload.forEach((item: any) => {
                        try {
                            if (item?.org_id && item?.org_id != null &&
                                item?.values && Array.isArray(item?.values) && item?.values?.length) {
                                const orgId = parseInt(item?.org_id)
                                const values = item?.values?.map((it: any) => {
                                    return {
                                        "macAddress": it?.device_serial,
                                        "vendor": it?.vendor,
                                        "clientName": it?.client_name,
                                        "venueId": it?.venue_id,
                                        "orgId": it?.org_id,
                                        // "timestamp": new Date(it?.timestamp).toJSON(),
                                        "clientType": it?.client_type,
                                        "band": it?.band,
                                        "channel": it?.channel,
                                        "infraName": it?.infra_name,
                                        "ipv4Address": it?.ipv4_addresses ? [
                                            it?.ipv4_addresses
                                        ] : [],
                                        "ipv6Address": it?.ipv6_addresses ? [
                                            it?.ipv6_addresses
                                        ] : [],
                                        "ssid": it?.ssid,
                                        "vlan": it?.vlan,
                                        "port": it?.port,
                                        "infraId": it?.infra_id,
                                        "networkId": it?.network_id,
                                        "connectedTime": it?.connected,
                                        "lastStatusAt": new Date(it?.last_status_at || it?.timestamp).toJSON(),
                                        "clientMac": it?.mac,
                                        "rssi": it?.rssi,
                                        ...infraCategoryPayload
                                    }
                                })
                                this.socketMessageHandler.notifyByorgId(orgId,
                                    {
                                        category: "DEVICE_CONNECT_LIST",
                                        data: values
                                    })
                            }
                        } catch (e) {
                            this.error(`broadcastUEFromSwitchStatePayload: [${item?.org_id}] Error:`,e);
                        }
                    })
                }
            }
        } catch (e) {
            this.error(`broadcastUEFromSwitchStatePayload: Error:`,e);
        }
    }
    async broadcastUEFromAPStatePayload(payload: any): Promise<void> {
        try {

            /**
             
            Join
{"mac":"b8:27:eb:f4:91:07","timestamp":"2025-04-08T09:37:22.000Z","org_id":23,"venue_id":15476,"infra_id":93234,"infra_name":"AP-105","device_serial":"0ce0fcd79f0d","vendor":"Raspberry Pi Foundation","ipv4_addresses":"192.168.1.249","client_type":"wired","port":"LAN","event_type":"client.join.pipeline"}
 
Leave
{"mac":"b8:27:eb:f4:91:07","device_serial":"0ce0fcd79f0d","org_id":23,"venue_id":15476,"infra_id":93234,"client_type":"wired","port":"LAN","timestamp":"2025-04-08T09:39:18.191Z","event_type":"client.leave.pipeline"}
 
Join columns
mac, timestamp, org_id, venue_id, infra_id, infra_name, device_serial, network_id, band, rx_phy_rate, tx_phy_rate, channel, channel_width, connected_time, rssi, vendor, ssid, ipv4_addresses, ipv6_addresses, client_type, port, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, event_type, client_name
 
Leave columns
mac, device_serial, org_id, venue_id, infra_id, client_type, port, vlan, ssid, band, channel, rssi, timestamp, event_type
 
            **/
            const type = payload?.event_type
            const orgId = parseInt(payload?.org_id)

            let infraCategoryPayload = { "infraCategory": 1 }
            if (type == 'client.leave.pipeline') {
                        try {
                            this.socketMessageHandler.notifyByorgId(orgId,
                                {
                                    category: "DEVICE_DISCONNECT_LIST",
                                        data: [
                                            {
                                                "macAddress": payload?.device_serial,
                                                "venueId": payload?.venue_id,
                                                "orgId": payload?.org_id,
                                                "timestamp": payload?.timestamp,
                                                "infraId": payload?.infra_id,
                                                "clientMac": payload?.mac,
                                                "clientType": payload?.client_type,
                                                "vlan": payload?.vlan,
                                                "port": payload?.port,
                                                "band": payload?.band,
                                                "channel": payload?.channel,
                                                "ssid": payload?.ssid,
                                                "networkId": payload?.network_id,
        
                                                "rssi": payload?.rssi,
                                                ...infraCategoryPayload
                                            }
                                        ]
                                    })
                            
                        } catch (e) {
                            this.error(`broadcastUEFromAPStatePayload: [${payload?.org_id}] Error:`,e);
                        }
                return

            } else if (type == 'client.join.pipeline') {
                        try {
                               
                                this.socketMessageHandler.notifyByorgId(orgId,
                                    {
                                        category: "DEVICE_CONNECT_LIST",
                                        data: [{
                                            "macAddress": payload?.device_serial,
                                            "vendor": payload?.vendor,
                                            "clientName": payload?.client_name,
                                            "venueId": payload?.venue_id,
                                            "orgId": payload?.org_id,
                                            // "timestamp": new Date(it?.timestamp).toJSON(),
                                            "clientType": payload?.client_type,
                                            "band": payload?.band,
                                            "channel": payload?.channel,
                                            "infraName": payload?.infra_name,
                                            "ipv4Address": payload?.ipv4_addresses ? [
                                                payload?.ipv4_addresses
                                            ] : [],
                                            "ipv6Address": payload?.ipv6_addresses ? [
                                                payload?.ipv6_addresses
                                            ] : [],
                                            "ssid": payload?.ssid,
                                            "vlan": payload?.vlan,
                                            "port": payload?.port,
                                            "infraId": payload?.infra_id,
                                            "networkId": payload?.network_id,
                                            "connectedTime": payload?.connected_time,
                                            "lastStatusAt": new Date(payload?.last_status_at || payload?.timestamp).toJSON(),
                                            "clientMac": payload?.mac,
                                            "rssi": payload?.rssi,
                                            ...infraCategoryPayload
                                        }]
                                    })
                            }
                         catch (e) {
                            this.error(`broadcastUEFromStatePayload: [${payload?.org_id}] Error:`,e);
                        }
                    
                
            }
        } catch (e) {
            this.error(`broadcastUEFromAPStatePayload: Error:`,e);
        }
    }

    /**
     * This function broadcasts the AP status to the parent organizations.
     * It retrieves the parent organizations from the cache and notifies them using the socket message handler.
     *
     * @param payload - The payload containing the AP status information.
     * @param payload.orgId - The organization ID of the AP.
     * @param payload.infraItemId - The infrastructure item ID of the AP.
     * @param payload.newStatus - The new status of the AP.
     *
     * @returns {Promise<void>} - A Promise that resolves when the AP status notifications are sent.
     */
    async broadcastAPStatus(payload: any): Promise<void> {
        try {
            if (!payload.orgId || payload?.newStatus == payload?.oldStatus) {
                return
            }
            var parent_orgs = await this.orgCache.getParentwithSelf(payload.orgId)

            for (var pId of parent_orgs) {
                let message: SocketPayload = {
                    category: "AP_STATUS",
                    data: {
                        infraItemId: payload?.infraItemId,
                        orgId: pId,
                        status: payload.newStatus == 'connected' ? 'online' : (payload.newStatus == 'disconnected' ? 'offline' : (payload.newStatus == 'pending' ? 'pending' : ''))
                    }
                }
                this.socketMessageHandler.notifyByorgId(pId, message);
            }

        } catch (e) {
            this.error(`broadcastAPStatus: Error: `,e);
        }
    }

    /**
     * This function broadcasts the device boot status to the parent organizations.
     * It retrieves the parent organizations from the cache and notifies them using the socket message handler.
     *
     * @param socketMessage - The socket message containing the device boot status information.
     * @param socketMessage.id - The identifier of the device.
     * @param socketMessage.message - The message payload containing the device boot status.
     * @param socketMessage.message.category - The category of the message, in this case, 'DEVICE_BOOT_UP'.
     * @param socketMessage.message.data - The data payload containing the device boot status details.
     * @param socketMessage.message.data.orgId - The organization ID of the device.
     *
     * @returns {Promise<void>} - A Promise that resolves when the device boot status notifications are sent.
     */
    async broadcastBootStatus(socketMessage: SocketMessage): Promise<void> {
        try {
            if (!socketMessage) {
                return
            }
            var parent_orgs = await this.orgCache.getParentwithSelf(socketMessage?.message?.data?.orgId)

            for (var pId of parent_orgs) {

                this.socketMessageHandler.notifyByorgId(pId, socketMessage?.message);
            }

        } catch (e) {
            this.error(`broadcastBootStatus: Error:`,e);
        }
    }

}

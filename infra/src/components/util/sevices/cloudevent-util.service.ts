import {BindingScope, inject, injectable} from "@loopback/core";
import {BaseLogger} from '../../../logging/base-logger';
import {KafkaBindings} from '../../kafka/keys';
import {KafkaProducerHandler} from '../../kafka/services';
import { ContextTags } from "@loopback/core";
import { UtilBindings } from "../keys";
import {CacheBindings, InfraModelCache} from '../../cache';
import {CATEGORY_SWITCH, ConfigStatus, connectionEventData, disconnectionEvent} from '../../../constants/string';
import {apEvent, EVENT_MAPPING, orgVenueStructure, venueEvent} from '../../../constants/constant';

@injectable({ tags: { [ContextTags.KEY]: UtilBindings.CLOUD_EVENT_UTIL }, scope: BindingScope.SINGLETON })
export class CloudEventUtil extends BaseLogger {
  constructor(
    @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
    @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,

  ) {
    super({
      method: "cloudevent",
      identifier: "CloudEvent",
      url: "URL//"
    });
  }

  /**
   * Publishes a categorized event onto the SEND_EVENT topic (cloud_websocket)
   * using the gateway's nested envelope shape. Single owner of that envelope
   * — every WS-bound event in the service should go through here.
   */
  async sendWsEvent(identityId: string, category: string, data: unknown): Promise<void> {
    try {
      await this.producer.send(KAFKA.TOPIC.SEND_EVENT, identityId, [
        {
          value: JSON.stringify({
            id: identityId,
            message: {
              category: KAFKA.CATEGORY.SEND_EVENT,
              data: {
                id: identityId,
                message: {category, data},
              },
            },
          }),
        },
      ]);
    } catch (e) {
      this.error(`sendWsEvent: [${identityId}] category=${category} Error :`, e);
    }
  }

  /**
   * Fan an infrastructure config-status change out on both channels the UI
   * and downstream services watch:
   *   1. SEND_EVENT topic (cloud_websocket) — WebSocket gateway → browser clients
   *   2. INFRASTRUCTURE_TOPIC (cloud_infrastructure) — peer services
   */
  async publishConfigStatus(
    identityId: string,
    infrastructure: any,
    status: ConfigStatus,
  ): Promise<void> {
    const payload = {
      infraItemId: infrastructure?.infraItemId,
      status,
      lastUpdatedAt: new Date().toISOString(),
    };

    this.info(`publishConfigStatus: [${identityId}] infraItemId=${payload.infraItemId} status=${status}`);

    await this.sendWsEvent(identityId, KAFKA.CATEGORY.INFRA_CONFIG_STATUS, payload);

    try {
      await this.producer.send(KAFKA.TOPIC.INFRASTRUCTURE_TOPIC, identityId, [
        {
          key: infrastructure?.macAddress ?? infrastructure?.infraItemId,
          value: JSON.stringify({
            id: identityId,
            message: {
              category: KAFKA.CATEGORY.CONFIG_STATUS_UPDATE,
              data: payload,
            },
          }),
        },
      ]);
    } catch (e) {
      this.error(`publishConfigStatus: [${identityId}] infraItemId=${payload.infraItemId} Error :`, e);
    }
  }

  async profileChange(data: any, identityId: string, key?: string) {
    try {

      this.info(`profileChange: user:${identityId} data: ${JSON.stringify(data)}`);

      if (
        !data.infraItemIds ||
        (data.infraItemIds && Array.isArray(data.infraItemIds) && !data.infraItemIds.length)
      ) {
        return;
      }

      let keyObj = {}
      if(key){
        keyObj = {key}
      }
      this.producer.send(
        KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
        identityId,
        [{...keyObj,
          value:JSON.stringify({
          id: identityId,
          message: {
            category: KAFKA.CATEGORY.PROFILE_CHANGE,
            data: data
          }
      })}]
    );
    } catch (err) {
      this.error(
        `profileChange: [${identityId}] Error : ${Util.stringifyError(err)}`
      );
    }
  }

  async sendEvent(data: any, identityId: string) {
    try {
      this.producer.send(
        KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
        identityId,
        [{value:data}]
      );
    } catch (err) {
      this.error(
        `sendEvent: [${identityId}] Error : ${Util.stringifyError(err)}`
      );
    }
  }

//   async _connectionEvent1(data: any, identityId: string) {
//     try {
//       this.producer.send(
//         KAFKA.TOPIC.CONNECTION,
//         identityId,
//         [{value:data}]
//       );
//     } catch (e) {
//       this.error(`connectionEvent: [${identityId}] Error :`,e);
//     }
//   }
  async connectionEvent(category: 'cloud_disconnect_mark' | 'cloud_connect_mark' | 'cloud_disconnection', eventData: connectionEventData, identityId: string) {
          try {
              this.info(`connectionEvent: [${identityId}] Event Data : ${JSON.stringify(eventData)}`);
              var data: disconnectionEvent = {
                  system: {},
                  payload: {
                      [category]: {
                          ...eventData,
                          timestamp: Math.floor(Date.now() / 1000),
                      }
                  }
              }
              this.producer.send(
                  KAFKA.TOPIC.CONNECTION,
                  identityId,
                  [{value: JSON.stringify(data)}]
              );
          } catch (err) {
              this.error(
                  `connectionEvent: [${identityId}] Error :`, err
              );
          }
      }


  async updateRecordCommand(data: any, identityId: string = "Unknown") {
    try {

      this.info(`updateRecordCommand: user:${identityId} data: ${JSON.stringify(data)}`);

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY                                                     ,
          data: data,
        },
      })

      this.sendEvent(eventData, identityId);

      this.producer.send(
        KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
        identityId,
        [{value:eventData}]
      );


    } catch (e) {
      this.error(`updateRecordCommand: [${identityId}] Error :`,e);
    }
  }

  async recordCommand(data: any, identityId: string = "Unknown") {
    try {

      this.info(`recordCommand: user:${identityId} data: ${JSON.stringify(data)}`);

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.COMMAND_HISTORY,
          data: data,
        },
      })

      this.sendEvent(eventData, identityId);

      this.producer.send(
        KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
        identityId,
        [{value:eventData}]
      );


    } catch (e) {
      this.error(`recordCommand: [${identityId}] Error :`,e);
    }
  }

  async createCloudEvent(infraItem: any, identityId: string, operation:string ,eventType: string = 'Configuration Success') {
    try {
      const switchInfraTypeIds = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);
      var event_data: apEvent = {
        system: {},
        payload: {
          payload: {
            "infra_category_name": switchInfraTypeIds.includes(infraItem?.infraTypeId) ? "Switch" : "AP",
            "infra_name": infraItem?.infraDisplayName,
            operation: operation
          },
          serial: infraItem?.macAddress,
          configuration: infraItem?.configuration,
          timestamp: Math.floor(Date.now() / 1000),
          type: EVENT_MAPPING[eventType],
        },
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.EVENT_QUEUE,
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`createCloudEvent: [${identityId}] InfraId : ${infraItem.infraItemId} error :`,e);
    }
  }

  async createVenueEvent(orgs: orgVenueStructure[], operation: string ,identityId: string) {
    try {

      this.info(`createVenueEvent: user:${identityId} orgs: ${JSON.stringify(orgs)}`);

      var event_data: venueEvent = {
        system: {},
        payload: {
          payload: {
            operation: operation
          },
          orgs: orgs,
          timestamp: Math.floor(Date.now() / 1000),
          type: EVENT_MAPPING.Configuration,
        },
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.EVENT_QUEUE,
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`createVenueEvent: [${identityId}] VenueId : ${JSON.stringify(orgs)} error :`,e);
    }
  }

  async createNetworkAlarm(infraData: any, networkNames: any, identityId: string, description?: string, alertCode?: string) {
    try {
      this.info(`createNetworkAlarm: user:${identityId} networkNames: ${JSON.stringify(networkNames)} infraData ${JSON.stringify(infraData)}`);
      var event_data = {
        system: {},
        payload: {
          payload: {
            network_names: networkNames
          },
          impact: "High",
          display_name: description ?? "Too many networks",
          timestamp: Math.floor(Date.now() / 1000),
          alert_type: "N0",
          org_id: infraData.orgId,
          alert_id: infraData.infraItemId,
          infra_id: infraData.infraItemId,
          venue_id: infraData.venueId,
          infra_name: infraData.infraDisplayName,
          serial: infraData.macAddress,
          infra_category: "ap"
        }
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.ALERT,
          alert_code: alertCode ?? "alr_5",
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`createNetworkAlarm: [${identityId}] macAddress : ${infraData.macAddress} error :`,e);
    }
  }

  async bannedClientEvent(clientData: any, identityId: string) {
    try {
      this.info(`bannedClientEvent: user:${identityId} clientData: ${JSON.stringify(clientData)}`);
      var event_data = {
        system: {},
        payload: {
          payload: {
            "network_id": clientData.networkId
          },
          timestamp: Math.floor(Date.now() / 1000),
          mac: clientData.mac,
          org_id: clientData.orgId,
          ssid: clientData.networkName,
          type: EVENT_MAPPING.BannedClient
        }
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.EVENT_QUEUE,
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`bannedClientEvent: [${identityId}] mac : ${clientData.mac} error :`,e);
    }
  }

  async removebannedClientEvent(clientData: any, identityId: string) {
    try {
      this.info(`removebannedClientEvent: user:${identityId} clientData: ${JSON.stringify(clientData)}`);
      var event_data = {
        system: {},
        payload: {
          payload: {
            "network_id": clientData.networkId
          },
          timestamp: Math.floor(Date.now() / 1000),
          mac: clientData.mac,
          org_id: clientData.orgId,
          ssid: clientData.networkName,
          type: EVENT_MAPPING.BannedClientRemove
        }
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.EVENT_QUEUE,
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`removebannedClientEvent: [${identityId}] mac : ${clientData.mac} error :`,e);
    }
  }

  async createModelMismatchAlarm(
    infraData: any,
    mismatch: {reportedModel?: string; suggestedInfraTypeId?: number; suggestedModelName?: string; suggestedTipDeviceType?: string},
    identityId: string,
  ) {
    try {
      this.info(`createModelMismatchAlarm: user:${identityId} infraItemId:${infraData.infraItemId} mismatch:${JSON.stringify(mismatch)}`);
      const event_data = {
        system: {},
        payload: {
          payload: {
            reported_model: mismatch.reportedModel ?? null,
            suggested_infra_type_id: mismatch.suggestedInfraTypeId ?? null,
            suggested_model_name: mismatch.suggestedModelName ?? null,
            suggested_tip_device_type: mismatch.suggestedTipDeviceType ?? null,
          },
          impact: "High",
          display_name: "Device model mismatch",
          timestamp: Math.floor(Date.now() / 1000),
          alert_type: "N0",
          org_id: infraData.orgId,
          alert_id: infraData.infraItemId,
          infra_id: infraData.infraItemId,
          venue_id: infraData.venueId,
          infra_name: infraData.infraDisplayName,
          serial: infraData.macAddress,
          infra_category: infraData.infraCategory === 2 ? "switch" : "ap",
        },
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.ALERT,
          alert_code: "alr_17",
          data: event_data,
        },
      });

      this.sendEvent(eventData, identityId);
    } catch (e) {
      this.error(`createModelMismatchAlarm: [${identityId}] macAddress : ${infraData.macAddress} error :`, e);
    }
  }

  async createModelMismatchAck(infraData: any, identityId: string) {
    try {
      this.info(`createModelMismatchAck: user:${identityId} infraItemId:${infraData.infraItemId}`);
      const event_data = {
        system: {},
        payload: {
          payload: {},
          timestamp: Math.floor(Date.now() / 1000),
          alert_type: "N0",
          display_name: "Device model mismatch",
          org_id: infraData.orgId,
          alert_id: infraData.infraItemId,
          infra_id: infraData.infraItemId,
          serial: infraData.macAddress,
        },
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.ALERT_ACK,
          alert_code: "alr_17",
          data: event_data,
        },
      });

      this.sendEvent(eventData, identityId);
    } catch (e) {
      this.error(`createModelMismatchAck: [${identityId}] macAddress : ${infraData.macAddress} error :`, e);
    }
  }

  async createAlertAck(infraData: any, identityId: string) {
    try {
      this.info(`createAlertAck: user:${identityId} infraData ${JSON.stringify(infraData)}`);
      var event_data = {
        system: {},
        payload: {
          payload: {},
          timestamp: Math.floor(Date.now() / 1000),
          alert_type: "N0",
          display_name: "Too many networks",
          org_id: infraData.orgId,
          alert_id: infraData.infraItemId,
          infra_id: infraData.infraItemId,
          serial: infraData.macAddress
        }
      };

      const eventData = JSON.stringify({
        id: identityId,
        message: {
          category: KAFKA.CATEGORY.ALERT_ACK,
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (e) {
      this.error(`createAlertAck: [${identityId}] macAddress : ${infraData.macAddress} error :`,e);
    }
  }
}

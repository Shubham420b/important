import {BindingScope, inject, injectable} from "@loopback/core";
import {
  CATEGORY_SWITCH,
  EVENT_MAPPING,
  apEvent,
  orgVenueStructure,
  venueEvent,
} from "../constants";
import {BaseLogger} from '../logging';
import {KafkaBindings, KafkaProducerHandler} from '../components';

@injectable({scope: BindingScope.TRANSIENT})
export class CloudEventService extends BaseLogger {
  constructor(
    @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
  ) {
    super({
      method: "cloudevent",
      identifier: "CloudEvent",
      url: "URL//"
    });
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

  async connectionEvent(data: any, identityId: string) {
    try {
      this.producer.send(
        KAFKA.TOPIC.DISCONNECTION,
        identityId,
        [{value:data}]
      );
    } catch (err) {
      this.error(                                                                                                    
        `connectionEvent: [${identityId}] Error : ${Util.stringifyError(err)}`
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


    } catch (err) {
      this.error(
        `updateRecordCommand: [${identityId}] Error : ${Util.stringifyError(err)}`
      );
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


    } catch (err) {
      this.error(
        `recordCommand: [${identityId}] Error : ${Util.stringifyError(err)}`
      );
    }
  }

  async createCloudEvent(infraItem: any, identityId: string, operation:string ,eventType: string = 'Configuration Success') {
    try {
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);
      var event_data: apEvent = {
        system: {},
        payload: {
          payload: {
            "infra_category_name": AP.includes(infraItem?.infraTypeId) ? "Switch" : "AP",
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

    } catch (err) {
      this.error(
        `createCloudEvent: [${identityId}] InfraId : ${infraItem.infraItemId} error : ${Util.stringifyError(
          err
        )}`
      );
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

    } catch (err) {
      this.error(
        `createVenueEvent: [${identityId}] VenueId : ${JSON.stringify(orgs)} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async createNetworkAlarm(infraData: any, networkNames: any, identityId: string) {
    try {
      this.info(`createNetworkAlarm: user:${identityId} networkNames: ${JSON.stringify(networkNames)} infraData ${JSON.stringify(infraData)}`);
      var event_data = {
        system: {},
        payload: {
          payload: {
            network_names: networkNames
          },
          impact: "High",
          display_name: "Too many networks",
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
          alert_code: "alr_5",
          data: event_data,
        },
      })

      this.sendEvent(eventData, identityId);

    } catch (err) {
      this.error(
        `createNetworkAlarm: [${identityId}] macAddress : ${infraData.macAddress} error : ${Util.stringifyError(err)}`
      );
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

    } catch (err) {
      this.error(
        `bannedClientEvent: [${identityId}] mac : ${clientData.mac} error : ${Util.stringifyError(err)}`
      );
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

    } catch (err) {
      this.error(
        `removebannedClientEvent: [${identityId}] mac : ${clientData.mac} error : ${Util.stringifyError(err)}`
      );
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

    } catch (err) {
      this.error(
        `createAlertAck: [${identityId}] macAddress : ${infraData.macAddress} error : ${Util.stringifyError(err)}`
      );
    }
  }
}

import {BindingScope, config, inject, injectable} from "@loopback/core";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";
import {UtilBindings} from '../../util/keys';
import {DeviceConnectionObserverUtil} from '../../util';
import {extractDeviceCapabilities, hasExtractor} from './extractors/device-capabilities-extractors';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.CONNECTION],
  config: {groupId: 'cgw-connection'},
  fromBeginning: true,
  tag: 'cgw-cnc',
  useRandomGroupId: false
})
export class CGWConnectionProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @inject(UtilBindings.DEVICE_CONNECTION_OBSERVER) private deviceConnectionObserver: DeviceConnectionObserverUtil,
  ) {
    super({method: 'msgproc', identifier: options?.config?.groupId || 'Kafka'})
  }

  /**
   * Each message on the `connection` topic is parsed and, if its `raw_data.type`
   * has a registered extractor, forwarded to the DeviceConnectionObserver. The
   * processor itself owns only Kafka-transport concerns (deserialize, route,
   * surface errors) — every device-domain side effect (model-mismatch detection,
   * uuid-driven config push, future hooks) lives behind the observer.
   */
  async process({topic, message}: EachMessagePayload): Promise<void> {
    try {
      this.info(`connection process: [topic: ${JSON.stringify(topic)}] ${JSON.stringify(message)}`);
      const messageValue = message.value?.toString();
      this.debug(`process: [topic: ${topic}] ${messageValue}`);
      if (!messageValue) return;

      const {raw_data}: any = extractKafkaPayload(topic, messageValue);
      const eventType: string | undefined = raw_data?.type;
      if (!hasExtractor(eventType)) return;

      await this.deviceConnectionObserver.onConnectionEvent(
        raw_data?.infra_group_infra,
        eventType,
        {
          capabilities: extractDeviceCapabilities(eventType, raw_data),
          changes: Array.isArray(raw_data?.changes) ? raw_data.changes : undefined,
          siteId: raw_data?.infra_group_id,
        },
      );
    } catch (e) {
      this.error(`process: [topic: ${topic}] Error processing message: `, e);
    }
  }
}

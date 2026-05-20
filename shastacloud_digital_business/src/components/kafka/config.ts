import { KafkaBindings } from "./keys"
import { TopicJson } from "./types";

export const ConfigMap = {
    [KafkaBindings.CONSUMER_ENABLED.key]: (options?: {}):boolean => {
        return process.env?.KAFKA_CONSUMER_ENABLED != 'false';
    }
}

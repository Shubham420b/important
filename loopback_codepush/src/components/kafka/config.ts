import { KafkaBindings } from "./keys"

export const ConfigMap = {
    [KafkaBindings.CONSUMER_ENABLED.key]: (options?: {}):boolean => {
        return process.env?.KAFKA_CONSUMER_ENABLED != 'false';
    }
}

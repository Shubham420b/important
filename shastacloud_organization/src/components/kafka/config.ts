import { KafkaBindings } from "./keys"
import { topicList } from "./kafka-topics";
import { TopicJson } from "./types";

export const ConfigMap = {
    [KafkaBindings.CONSUMER_ENABLED.key]: (options?: {}):boolean => {
        return process.env?.KAFKA_CONSUMER_ENABLED != 'false';
    },
    [KafkaBindings.KAFKA_TOPIC_MANAGE_ENABLED.key]: (options?: {}):boolean => {
        return process.env?.KAFKA_TOPIC_MANAGE_ENABLED != 'false';
    },
    [KafkaBindings.TOPIC_JSON.key]: ():TopicJson[] => {
        return Object.values(KAFKA.TOPIC).map((topic: string) => {
            const _topicConfig = topicList[topic];
            return {topic: topic,
                numPartitions: _topicConfig.numPartitions,
                replicationFactor: _topicConfig.replicationFactor,
                configEntries: [{name:process.env.RETENTION_KEY,value:_topicConfig.rtentionPeriodMs}]
         }
        })
    }
}

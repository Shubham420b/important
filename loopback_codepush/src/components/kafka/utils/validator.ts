import { group } from "console";
import { KafkaConsumerOptions } from "../types";

export function validateConsumerOptions(consumerOptions: KafkaConsumerOptions[]) {
    const setGroupId = new Set<string>();
    const setKey = new Set<string>();

    const errors = (consumerOption: KafkaConsumerOptions) => {
        const errorArr = [];
        const { topics, config, processorBindingKey } = consumerOption;
        const key = processorBindingKey?.key!;
        if (setKey.has(key)) {
            errorArr.push(`[${key}]: processorBindingKey.key already exists '${key}'`)
        } else {
            setKey.add(key)
        }
        if (!topics.length) {
            errorArr.push(`[${key}]: topics must have atleast one element`)
        } else if (topics.filter((topic: string | RegExp) => !topic).length) {
            errorArr.push(`[${key}]: topics have atleast one element as empty string`)
        } else if (topics.length != Array.from(new Set(topics)).length) {
            errorArr.push(`[${key}]: topics have duplicate element ${topics}`)
        }

        if ('groupId' in config) {
            if (!config.groupId) {
                errorArr.push(`[${key}]: config has groupId as empty string`)
            }
            if (setGroupId.has(config.groupId)) {
                errorArr.push(`[${key}]: groupId already exists '${config.groupId}'`)
            } else {
                setGroupId.add(config.groupId)
            }

        } else {
            errorArr.push(`[${key}]: config does not have groupId attribute`)
        }
        return errorArr
    }
    return consumerOptions.map(errors).filter(errors => errors.length)
}
import { CloudKafkaMessage } from "../types"

export const extractKafkaPayload = (topic: string, kafkaMessageString: string) => {
    try {
        if (!kafkaMessageString) {
            console.debug(`extractKafkaPayload: [${topic}] message.value is null`)
            return { id: '', category: '', raw_data: {}, data: {} }
        }
        let kafkaMessage: CloudKafkaMessage = JSON.parse(kafkaMessageString)
        if (!kafkaMessage.id) {
            console.debug(`extractKafkaPayload: [${topic}] id not found`)
            return { id: '', category: '', raw_data: kafkaMessage, data: {} }
        }
        if (!kafkaMessage.message || !kafkaMessage.message.category || !kafkaMessage.message.data) {
            console.debug(`extractKafkaPayload: [${topic}] no message found`)
            return { id: kafkaMessage.id, raw_data: kafkaMessage, category: '', data: {} }
        }
        return { id: kafkaMessage.id, raw_data: kafkaMessage, category: kafkaMessage.message.category, data: kafkaMessage.message.data }
    } catch (e) {
        console.error(`extractKafkaPayload: [${topic}] `, e)
        return { id: '', category: '',raw_data: {}, data: {}}
    }
}
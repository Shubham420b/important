import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../../../logging";
import { CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGW_TYPE, GGW_REQUEST_TIMEOUT } from "../constant";
import { KafkaProducerHandler } from "../../kafka";
import { KafkaBindings } from "../../kafka/keys";
import { CGWRequestOptions, CGWRequestPayload, CGWResponsePayload, CGWRequestMap, CGWTopicInfoMap, CGWSitePartitionMap } from "../types";

import { CGWBindings } from "../keys";
const uuid = require("uuid");


@injectable({ tags: { [ContextTags.KEY]: CGWBindings.CGW_REQ_HANDLER }, scope: BindingScope.SINGLETON })
export class CGWRequestHandler extends BaseLogger {
    constructor(
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap,
        @inject(CGWBindings.CGW_REQUEST_MAP) private cgwReqMap: CGWRequestMap,
        @inject(CGWBindings.CGW_PARTITION_MAP) private cgwSitePartitionMap: CGWSitePartitionMap,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({ method: 'cgw', identifier: 'cgw-req' })
    }
    /**
     * Handles CGW (Cloud Gateway) requests by sending them to the Kafka producer and managing the response.
     *
     * @param payload - The payload to be sent in the CGW request.
     * @param options - Additional options for the request.
     *
     * @returns A Promise that resolves to the response payload or rejects with an error.
     *
     * @throws Throws an error if CGW is not enabled, no consumer is found for the topic, or no consumer partition is available.
     */
    public request(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        if(!this.CGW_ENABLED){
            this.debug('CGW is not enabled')
            throw ({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED})
        }
        payload.uuid = payload.uuid || uuid.v4();
        options = {identityId: 'unknown', requestTimeoutMS: GGW_REQUEST_TIMEOUT, ...options}
        const cncResInfo = this.cgwTopicInfoMap.get(KAFKA.TOPIC.CGW_CNC_RES)
        if (!cncResInfo) {
            this.debug(`No consumer found for ${KAFKA.TOPIC.CGW_CNC_RES} in current pod`)
            throw ({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.NO_CONSUMER})
        }
        if (cncResInfo.partition.length) {
            //partitionInfo = { partition: cncResInfo.partition[0] }
            payload.consumer_metadata = {sender_partition: cncResInfo.partition[0], sender_id: cncResInfo.memberId}
        }else{
            this.debug(`No consumer partition found for ${KAFKA.TOPIC.CGW_CNC_RES} in current pod ${cncResInfo.memberId}`)
            throw ({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.NO_PARTITION})
        }

        if(payload.type == CGW_TYPE.DELETE_VENUE){
            this.cgwSitePartitionMap.delete(payload.infra_group_id);
        }

        return new Promise<any>(async (resolve, reject) => {
            await this.producer.send(
                KAFKA.TOPIC.CGW_CNC,
                options?.identityId!,
                [{
                    value: JSON.stringify(payload),
                    ...(this.cgwSitePartitionMap.has(payload.infra_group_id) && { key: this.cgwSitePartitionMap.get(payload.infra_group_id) + "" })
                }]
            );
            const timeout = setTimeout(() => {
                this.cgwReqMap.delete(payload.uuid!); // Remove from pending requests on timeout
                this.debug(`CGW Request timed out`)
                reject({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.TIMEOUT});
            }, options?.requestTimeoutMS!);
            this.cgwReqMap.set(payload.uuid!, { resolve, reject, timeout });
        })
    }

}

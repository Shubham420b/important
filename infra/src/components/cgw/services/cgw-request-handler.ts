import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGW_TYPE, GGW_REQUEST_TIMEOUT, GGW_REQUEST_TIMEOUT_V2} from "../constant";
import {KafkaProducerHandler} from "../../kafka";
import {KafkaBindings} from "../../kafka/keys";
import {CGWRequestOptions, CGWRequestPayload, CGWResponsePayload, CGWRequestMap, CGWTopicInfoMap, CGWRequestV2Map, CGWSitePartitionMap} from "../types";

import {CGWBindings} from "../keys";
const uuid = require("uuid");


@injectable({tags: {[ContextTags.KEY]: CGWBindings.CGW_REQ_HANDLER}, scope: BindingScope.SINGLETON})
export class CGWRequestHandler extends BaseLogger {
    constructor(
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap,
        @inject(CGWBindings.CGW_REQUEST_MAP) private cgwReqMap: CGWRequestMap,
        @inject(CGWBindings.CGW_REQUEST_V2_MAP) private cgwReqV2Map: CGWRequestV2Map,
        @inject(CGWBindings.CGW_SITE_PARTITION_MAP) private cgwSitePartitionMap: CGWSitePartitionMap,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({method: 'cgw', identifier: 'cgw-req'})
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

        this.debug(`CGW Request: ${JSON.stringify(payload)}`)
        if (!this.CGW_ENABLED) {
            this.debug('CGW is not enabled')
            throw ({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED})
        }
        const isMessageEnqueueReq = payload.type == CGW_TYPE.COMMAND ? true : false;
        payload.uuid = payload.uuid || uuid.v4();
        options = {ignoreFirstSuccessResponse: false, identityId: 'unknown', requestTimeoutMS: GGW_REQUEST_TIMEOUT, requestTimeoutV2MS: GGW_REQUEST_TIMEOUT_V2, ...options}
        const cncResInfo = this.cgwTopicInfoMap.get(KAFKA.TOPIC.CGW_CNC_RES)
        if (!cncResInfo) {
            this.debug(`No consumer found for ${KAFKA.TOPIC.CGW_CNC_RES} in current pod`)
            throw ({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.NO_CONSUMER})
        }

        if (cncResInfo.partition.length) {
            payload.consumer_metadata = {sender_partition: cncResInfo.partition[0], sender_id: cncResInfo.memberId}
        } else {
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

            let timeoutV2: NodeJS.Timeout;

            const timeout = setTimeout(() => {
                this.cgwReqMap.delete(payload.uuid!); // Remove from pending requests on timeout
                if (isMessageEnqueueReq) {
                    this.cgwReqV2Map.delete(payload.uuid!);
                    clearTimeout(timeoutV2);
                }
                this.debug(`CGW Request1 timed out`)
                reject({message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.TIMEOUT, uuid: payload.uuid});
            }, options?.requestTimeoutMS!);


            const _resolve = (response: any) => {
                if (response.error || response.error_message) {
                    this.cgwReqV2Map.delete(payload.uuid!);
                    clearTimeout(timeoutV2);
                    this.debug(`CGW Request Response1: ${JSON.stringify(response)}`)
                    return resolve({
                        ...response,
                        uuid: payload.uuid
                    })

                }

                if (options?.ignoreFirstSuccessResponse && isMessageEnqueueReq) {
                    return;
                } else {
                    // Include UUID in the response
                    resolve({
                        ...response,
                        uuid: payload.uuid
                    })
                }

            }
            const _reject = (error: any) => {
                reject({...error, uuid: payload.uuid})
            }

            this.cgwReqMap.set(payload.uuid!, {resolve: _resolve, reject: _reject, timeout});
            if (isMessageEnqueueReq) {
                timeoutV2 = setTimeout(() => {
                    this.cgwReqV2Map.delete(payload.uuid!); // Remove from pending requests on timeout
                    this.debug(`CGW For 2nd Response, Request timed out`)

                    if (options?.ignoreFirstSuccessResponse && isMessageEnqueueReq) {
                        return reject({error: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.TIMEOUT, uuid: payload.uuid});
                    }

                    const {callback} = options as CGWRequestOptions;
                    if (callback instanceof Function) {
                        callback({error: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.TIMEOUT, uuid: payload.uuid}, options)
                    }
                }, options?.requestTimeoutV2MS!);
                const _resolveV2 = (response: any) => {

                    this.debug(`CGW For 2nd Response : ${JSON.stringify(response)}`);
                    if (options?.ignoreFirstSuccessResponse && isMessageEnqueueReq) {
                        return resolve({
                            ...response,
                            uuid: payload.uuid
                        })
                    }

                    const {callback} = options as CGWRequestOptions;
                    if (callback instanceof Function) {
                        callback({...response, uuid: payload.uuid}, options);
                    }
                }
                this.cgwReqV2Map.set(payload.uuid!, {resolve: _resolveV2, timeout: timeoutV2});
            }
        })
    }

}

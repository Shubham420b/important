import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {MPSK_ERROR_CODE, MPSK_ERROR_MESSAGE, MPSK_REQUEST_TIMEOUT} from "../constant";
import {KafkaProducerHandler} from "../../kafka";
import {KafkaBindings} from "../../kafka/keys";
import {MPSKRequestOptions, MPSKRequestPayload, MPSKResponsePayload, MPSKRequestMap, MPSKTopicInfoMap} from "../types";
import {MPSKBindings} from "../keys";
const uuid = require("uuid");


@injectable({tags: {[ContextTags.KEY]: MPSKBindings.MPSK_REQ_HANDLER}, scope: BindingScope.SINGLETON})
export class MPSKRequestHandler extends BaseLogger {
    constructor(
        @inject(MPSKBindings.MPSK_TOPIC_INFO_MAP) private mpskTopicInfoMap: MPSKTopicInfoMap,
        @inject(MPSKBindings.MPSK_REQUEST_MAP) private mpskReqMap: MPSKRequestMap,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
    ) {
        super({method: 'mpsk', identifier: 'mpsk-req'})
    }
    
    /**
     * Handles MPSK requests by sending them to the Kafka producer and managing the response.
     * 
     * KEY DIFFERENCE FROM CGW:
     * - No partition-based routing
     * - Uses different group IDs per pod
     * - All pods receive all messages
     * - Filtering happens based on UUID matching
     *
     * @param payload - The payload to be sent in the MPSK request.
     * @param options - Additional options for the request.
     *
     * @returns A Promise that resolves to the response payload or rejects with an error.
     *
     * @throws Throws an error if MPSK is not enabled or no consumer is found for the topic.
     */
    public request(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {

        this.debug(`MPSK Request: ${JSON.stringify(payload)}`)
 
        // Generate UUID for this request
        payload.uuid = payload.uuid || uuid.v4();
        console.log("Generated UUID for MPSK request:", payload.uuid);
        options = {identityId: 'unknown', requestTimeoutMS: options?.requestTimeoutMS || MPSK_REQUEST_TIMEOUT, ...options}
        
        const mpskResInfo = this.mpskTopicInfoMap.get(KAFKA.TOPIC.MPSK_RES)
        if (!mpskResInfo) {
            this.debug(`No consumer found for ${KAFKA.TOPIC.MPSK_RES} in current pod`)
            throw ({message: MPSK_ERROR_MESSAGE, code: MPSK_ERROR_CODE.NO_CONSUMER})
        }

        // KEY DIFFERENCE: No partition metadata needed
        // Each pod has its own group ID and reads all messages
        // Response filtering happens via UUID matching in response handler
        
        return new Promise<any>(async (resolve, reject) => {
            // Send request to Kafka WITHOUT partition key
            // All MPSK service instances will receive this
            await this.producer.send(
                KAFKA.TOPIC.MPSK_REQ,
                options?.identityId!,
                [{
                    key: payload.db_name,
                    value: JSON.stringify(payload),
                }]
            );

            const timeout = setTimeout(() => {
                this.mpskReqMap.delete(payload.uuid!); // Remove from pending requests on timeout
                this.debug(`MPSK Request timed out for UUID: ${payload.uuid}`)
                reject({message: MPSK_ERROR_MESSAGE, code: MPSK_ERROR_CODE.TIMEOUT, uuid: payload.uuid});
            }, options?.requestTimeoutMS!);

            const _resolve = (response: any) => {
                this.debug(`MPSK Request Response: ${JSON.stringify(response)}`)
                resolve({
                    ...response,
                    uuid: payload.uuid
                })
            }
            
            const _reject = (error: any) => {
                reject({...error, uuid: payload.uuid})
            }

            // Store the request with UUID for later resolution
            this.mpskReqMap.set(payload.uuid!, {resolve: _resolve, reject: _reject, timeout});
        })

        // return new Promise<any>(async (resolve, reject) => {
        //     setTimeout(() => {resolve({
        //         uuid: payload.uuid,
        //         success: true
        //     });},200)
            
        // })
    }
}

import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {MPSKRequestMap, MPSKResponsePayload, MPSKTopicInfoMap} from "../types";
import {MPSKBindings} from "../keys";


@injectable({tags: {[ContextTags.KEY]: MPSKBindings.MPSK_RES_HANDLER}, scope: BindingScope.SINGLETON})
export class MPSKResponseHandler extends BaseLogger {
    constructor(
        @inject(MPSKBindings.MPSK_TOPIC_INFO_MAP) private mpskTopicInfoMap: MPSKTopicInfoMap,
        @inject(MPSKBindings.MPSK_REQUEST_MAP) private mpskReqMap: MPSKRequestMap,
    ) {
        super({method: 'mpsk', identifier: 'mpsk-res-handler'})
    }


    /**
     * Handles MPSK response payload using UUID-based filtering.
     * 
     * KEY DIFFERENCE FROM CGW:
     * - No partition-based routing
     * - No consumer ID matching
     * - All pods receive ALL messages (different group IDs)
     * - Filtering happens ONLY via UUID matching
     * - If UUID matches a pending request in this pod -> resolve
     * - If UUID doesn't match -> silently ignore (another pod will handle it)
     *
     * @param payload - The MPSK response payload containing the response_str.
     * @returns {Promise<void>} - A promise that resolves when the response is handled successfully.
     *
     * @remarks
     * The function performs the following steps:
     * 1. Extracts the topic and response_str from the payload.
     * 2. Checks if the response_str is not empty.
     * 3. Retrieves the topic information from the mpskTopicInfoMap.
     * 4. Parses the response_str to extract the UUID.
     * 5. Checks if this pod has a pending request for this UUID.
     * 6. If UUID matches -> resolve the promise.
     * 7. If UUID doesn't match -> ignore (another pod will handle it).
     */
    async handler(payload: {topic: string, partition: number, response_str: string}): Promise<void> {
        try {
            const {topic, partition, response_str} = payload
            
            if (response_str) {
                // const topicInfo = this.mpskTopicInfoMap.get(topic)
                
                // if (topicInfo) {
                    this.debug(`handler: topic: ${topic}, partition: ${partition}, response: ${response_str}`);
                    const response = JSON.parse(response_str)
                    
                    // KEY DIFFERENCE: UUID-based filtering ONLY
                    // No partition checks, no consumer ID checks
                    // Simply check if this pod has a pending request for this UUID
                    this.routeResponse(response)
                    
                // } else {
                //     // No topic found in mpskTopicInfoMap
                //     this.warn(`handler: topic: ${topic}: partition: ${partition}, No topic info found `);
                // }
            }
        }
        catch (e) {
            this.error(`handler: [topic: ${payload.topic}] Error handling response: `, e);
        }
    }

    /**
     * Routes the MPSK response payload to the corresponding request using the UUID.
     * 
     * KEY DIFFERENCE FROM CGW:
     * - Pure UUID-based matching
     * - If UUID found in mpskReqMap -> resolve
     * - If UUID not found -> silently ignore (not an error, another pod has this UUID)
     *
     * @param response - The MPSK response payload containing the UUID.
     *
     * @remarks
     * This function retrieves the UUID from the response and looks up the corresponding request in the mpskReqMap.
     * If a request is found in THIS pod, it clears the timeout, resolves the promise, and deletes the request from the map.
     * If no request is found, the response is silently ignored (another pod will handle it).
     *
     * @returns {void}
     */
    private routeResponse(response: MPSKResponsePayload): void {
        const { uuid } = response;
        
        if (uuid) {
            const requestInfo = this.mpskReqMap.get(uuid);
            
            if (requestInfo) {
                // This pod has a pending request for this UUID
                const {resolve, timeout} = requestInfo;
                
                if (timeout) {
                    clearTimeout(timeout);
                }
                
                if (resolve) {
                    this.mpskReqMap.delete(uuid);
                    resolve(response);
                    this.debug(`UUID ${uuid} matched and resolved in this pod`);
                }
            } else {
                // This pod doesn't have this UUID - another pod will handle it
                // This is NORMAL behavior, not an error
                this.debug(`UUID ${uuid} not found in this pod's request map - ignoring (another pod will handle it)`);
            }
        } else {
            this.warn(`Response received without UUID - cannot route`);
        }
    }
}

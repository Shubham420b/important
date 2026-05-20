import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {CGWRequestMap, CGWResponsePayload, CGWTopicInfoMap, CGWRequestV2Map, CGW_TYPE, CGWSitePartitionMap, CGWRequestMultiMap} from "../../cgw";
import {KafkaAdminHandler, KafkaProducer} from "../../kafka";
import {AssignerProtocol} from "kafkajs";
import {KafkaBindings} from "../../kafka/keys";
import {CGWBindings} from "../../cgw/keys";


@injectable({tags: {[ContextTags.KEY]: CGWBindings.CGW_RES_HANDLER}, scope: BindingScope.SINGLETON})
export class CGWResponseHandler extends BaseLogger {
    timeout: NodeJS.Timeout
    constructor(
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap,
        @inject(CGWBindings.CGW_REQUEST_MAP) private cgwReqMap: CGWRequestMap,
        @inject(CGWBindings.CGW_REQUEST_V2_MAP) private cgwReqV2Map: CGWRequestV2Map,
        @inject(CGWBindings.CGW_REQUEST_MULTI_MAP) private cgwReqMultiMap: CGWRequestMultiMap,
        @inject(CGWBindings.CGW_SITE_PARTITION_MAP) private cgwSitePartitionMap: CGWSitePartitionMap,
        @inject(KafkaBindings.ADMIN_HANDLER) private adminHandler: KafkaAdminHandler,
        @inject(KafkaBindings.PRODUCER) private producer: KafkaProducer,

    ) {
        super({method: 'cgw', identifier: 'cgw-res-handler'})
    }


    /**
       * Handles CGW response payload and routes it to the appropriate consumer based on consumer_id or partition.
       *
       * @param payload - The CGW response payload containing the topic, partition, headers, and response_str.
       * @returns {Promise<void>} - A promise that resolves when the response is handled successfully.
       *
       * @remarks
       * The function performs the following steps:
       * 1. Extracts the topic, partition, response_str, and headers from the payload.
       * 2. Checks if the response_str is not empty.
       * 3. Retrieves the topic information from the cgwTopicInfoMap.
       * 4. If the topic information is found, logs debug information and parses the response_str.
       * 5. Checks if the headers contain a consumer_id.
       * 6. If a consumer_id is found, compares it with the memberId from the topic information.
       * 7. If the consumer_ids match, calls the routeResponse function.
       * 8. If the consumer_ids do not match, identifies the correct consumer using the findRightConsumer function.
       * 9. If a correct consumer is found, sends the response to the correct partition using the Kafka producer.
       * 10. If no consumer_id is found in the headers, checks if the partition matches the topic information.
       * 11. If the partition matches, calls the routeResponse function.
       * 12. If no consumer_id or partition match, logs a warning and ignores the message.
       * 13. If no topic information is found, logs a warning.
       * 14. Catches and logs any errors that occur during the handling process.
       */
    async handler(payload: {topic: string, partition: number, consumer_metadata: {sender_id?: string}, response_str: string}): Promise<void> {
        try {
            const {topic, partition, response_str, consumer_metadata} = payload
            if (response_str) {
                const topicInfo = this.cgwTopicInfoMap.get(topic)
                if (topicInfo) {
                    this.debug(`handler: topic: ${topic}, partition: ${partition}, response: ${response_str}`);
                    const response = JSON.parse(response_str)
                    // Topic found in cgwTopicInfoMap
                    if (consumer_metadata?.sender_id) {
                        /**
                         * sender_id found in consumer_metadata.
                         * Here consumer_id check will be use.
                         */
                        if (topicInfo.memberId == consumer_metadata?.sender_id) {
                            // Right destination message received with consumer_id check
                            // call the callback here
                            this.routeResponse(response)
                        } else {
                            /**
                             * Wrong destination message received
                             * Need to indentify the right destination of the message receiver.
                             */
                            this.warn(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, pod_consumer_id: ${topicInfo.memberId}, Wrong destination message recevied.`)
                            const consumerInfo = await this.findRightConsumer(topic, topicInfo.groupId, consumer_metadata?.sender_id);
                            if (consumerInfo) {
                                response.consumer_metadata = {...consumer_metadata, sender_partition: consumerInfo.partitions[0]}
                                this.producer.send({topic, messages: [{value: JSON.stringify(response), partition: consumerInfo.partitions[0]}]})
                                this.info(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, pod_consumer_id: ${topicInfo.memberId}, correct_partition: ${consumerInfo.partitions[0]} sent the response to right destination.`)
                            }
                        }
                    }
                    // else {
                    //     /**
                    //      * No consumer_id found in the headers.
                    //      * Here partition check will be use.
                    //      */
                    //     if (topicInfo?.partition?.includes(partition)) {
                    //         // Right destination message received with partition check
                    //         // call the callback here
                    //         this.routeResponse(response)
                    //     } else {
                    //         // Ignoring message due to lack of consumer_id and partition mismatch.
                    //     }

                    // }
                } else {
                    //No topic found in cgwTopicInfoMap
                    this.warn(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, No topic info found `);
                }

            }
        }
        catch (e) {
            this.error(`handler: [topic: ${payload.topic}] Error handling response: `, e);
        }
    }
    /**
       * Retrieves the correct consumer partition assignment for a given topic, group ID, and consumer ID.
       *
       * @param topic - The Kafka topic for which to retrieve the consumer partition assignment.
       * @param groupId - The Kafka consumer group ID.
       * @param consumerId - The consumer ID for which to find the partition assignment.
       *
       * @returns A Promise that resolves to an object containing the consumer's assigned partitions, or null if no assignment is found.
       *
       * @remarks
       * This function connects to the Kafka admin client, retrieves the consumer group offsets, and finds the member assignment
       * for the given consumer ID. If a member assignment is found, it extracts and returns the assigned partitions for the given topic.
       * If no member assignment is found, it logs a debug message and returns null.
       * If any error occurs during the process, it rejects the Promise with the error.
       */
    private findRightConsumer(topic: string, groupId: string, consumerId: string): Promise<any> {
        if (this.timeout) {
            clearTimeout(this.timeout);
        }
        return new Promise(async (resolve, reject) => {
            try {
                // 2. Get consumer group offsets (includes partition assignment)
                const groupInfo = await this.adminHandler.describeGroups([groupId]);
                if (groupInfo?.groups?.length > 0) {
                    const memberAssignment = groupInfo.groups[0].members.map((it: any) => {
                        if (it.memberAssignment) {
                            it.memberAssignment = AssignerProtocol.MemberAssignment.decode(it.memberAssignment)

                        }
                        return it
                    }).find(it => it.memberId == consumerId)?.memberAssignment;
                    if (!memberAssignment) {
                        this.debug(`No consumer found corresponding to consumerId: ${consumerId}`)
                        return resolve(null);
                    }
                    const partitions = memberAssignment?.assignment?.[topic] || [];
                    if (partitions.length) {
                        resolve({partitions: partitions})
                    } else {
                        resolve(null)
                    }

                } else {
                    resolve(null);
                }

            } catch (e) {
                reject(e)
            } finally {
                this.timeout = setTimeout(async () => {await this.adminHandler.disconnect();}, 5000);
            }

        })

    }

    /**
     * Routes the CGW response payload to the corresponding request using the UUID.
     *
     * @param response - The CGW response payload containing the UUID.
     *
     * @remarks
     * This function retrieves the UUID from the response and looks up the corresponding request in the cgwReqMap.
     * If a request is found, it clears the timeout, resolves the promise with the response, and deletes the request from the map.
     * If no request is found, the function does nothing.
     *
     * @returns {void}
     */
    private routeResponse(response: CGWResponsePayload): void {
        const {uuid, infra_group_id, kafka_partition_key, type} = response;
        if (kafka_partition_key != undefined) {
            this.cgwSitePartitionMap.set(infra_group_id, kafka_partition_key);
        }
        if (uuid) {
            const {resolve, timeout} = this.cgwReqMap.get(uuid) || {};
            if (timeout) {
                clearTimeout(timeout);
            }
            if (resolve) {
                this.cgwReqMap.delete(uuid);
                resolve(response);
            }
        }
        // For 2nd response handling
        if (uuid && type == CGW_TYPE.INFRA_REQUEST_RESULT) {
            const {resolve, timeout} = this.cgwReqV2Map.get(uuid) || {};
            if (timeout) {
                clearTimeout(timeout);
            }
            // if (resolve) {
            //     this.cgwReqV2Map.delete(uuid);
            //     resolve(response);
            // }
            if (resolve) {
                // If multi tracking has not started, this is the 2nd (final or pending) response
                if (!this.cgwReqMultiMap.has(uuid)) {
                    this.cgwReqV2Map.delete(uuid);
                }
                resolve(response);
            }
        }

        // Multi (3rd+) response handling: only when uuid is tracked in cgwReqMultiMap
        if (uuid && this.cgwReqMultiMap.has(uuid)) {
            const multiEntry = this.cgwReqMultiMap.get(uuid);
            const {resolve, timeout} = this.cgwReqV2Map.get(uuid) || {};
            if (timeout) {
                clearTimeout(timeout); // let resolver decide next timeout lifecycle
            }
            if (resolve) {
                resolve(response); // _resolveVMulti will increment attempts & finalize when needed
            }
        }
    }
}

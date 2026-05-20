import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {CGWRequestMap, CGWResponsePayload, CGWTopicInfoMap, CGWRequestV2Map, CGWSitePartitionMap} from "../types";
import {CGW_TYPE} from "../constant";
import {KafkaAdminHandler, KafkaProducer} from "../../kafka";
import {AssignerProtocol} from "kafkajs";
import {KafkaBindings} from "../../kafka/keys";
import {CGWBindings} from "../keys";


@injectable({tags: {[ContextTags.KEY]: CGWBindings.CGW_RES_HANDLER}, scope: BindingScope.SINGLETON})
export class CGWResponseHandler extends BaseLogger {
    timeout: NodeJS.Timeout
    constructor(
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap,
        @inject(CGWBindings.CGW_REQUEST_MAP) private cgwReqMap: CGWRequestMap,
        @inject(CGWBindings.CGW_REQUEST_V2_MAP) private cgwReqV2Map: CGWRequestV2Map,
        @inject(CGWBindings.CGW_SITE_PARTITION_MAP) private cgwSitePartitionMap: CGWSitePartitionMap,
        @inject(KafkaBindings.ADMIN_HANDLER) private adminHandler: KafkaAdminHandler,
        @inject(KafkaBindings.PRODUCER) private producer: KafkaProducer,
    ) {
        super({method: 'cgw', identifier: 'cgw-res-handler'})
    }

    async handler(payload: {topic: string, partition: number, consumer_metadata: {sender_id?: string}, response_str: string}): Promise<void> {
        try {
            const {topic, partition, response_str, consumer_metadata} = payload
            if (response_str) {
                const topicInfo = this.cgwTopicInfoMap.get(topic)
                if (topicInfo) {
                    this.debug(`handler: topic: ${topic}, partition: ${partition}, response: ${response_str}`);
                    const response = JSON.parse(response_str)
                    if (consumer_metadata?.sender_id) {
                        if (topicInfo.memberId == consumer_metadata?.sender_id) {
                            this.routeResponse(response)
                        } else {
                            this.warn(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, pod_consumer_id: ${topicInfo.memberId}, Wrong destination message recevied.`)
                            const consumerInfo = await this.findRightConsumer(topic, topicInfo.groupId, consumer_metadata?.sender_id);
                            if (consumerInfo) {
                                response.consumer_metadata = {...consumer_metadata, sender_partition: consumerInfo.partitions[0]}
                                this.producer.send({topic, messages: [{value: JSON.stringify(response), partition: consumerInfo.partitions[0]}]})
                                this.info(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, pod_consumer_id: ${topicInfo.memberId}, correct_partition: ${consumerInfo.partitions[0]} sent the response to right destination.`)
                            }
                        }
                    }
                } else {
                    this.warn(`handler: topic: ${topic}: partition: ${partition}, headers.consumer_id: ${consumer_metadata?.sender_id}, No topic info found `);
                }

            }
        }
        catch (e) {
            this.error(`handler: [topic: ${payload.topic}] Error handling response: `, e);
        }
    }

    private findRightConsumer(topic: string, groupId: string, consumerId: string): Promise<any> {
        if (this.timeout) {
          clearTimeout(this.timeout);
        }
        return new Promise(async (resolve, reject) => {
          try {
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

    private routeResponse(response: CGWResponsePayload): void {
        const { uuid, infra_group_id, kafka_partition_key, type } = response;
        if(kafka_partition_key != undefined){
            this.cgwSitePartitionMap.set(infra_group_id, parseInt(kafka_partition_key));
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
        if (uuid && type == CGW_TYPE.INFRA_REQUEST_RESULT) {
            const {resolve, timeout} = this.cgwReqV2Map.get(uuid) || {};
            if (timeout) {
                clearTimeout(timeout);
            }
            if (resolve) {
                this.cgwReqV2Map.delete(uuid);
                resolve(response);
            }
        }
    }
}

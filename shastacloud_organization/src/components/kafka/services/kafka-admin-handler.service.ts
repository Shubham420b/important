import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { AssignerProtocol, ConfigResourceTypes, GroupDescriptions } from "kafkajs";
import { KafkaAdmin, TopicJson } from "../types";
import { BaseLogger } from "../../../logging";
import { KafkaBindings } from "../keys";
import { CGWBindings } from "../../cgw";
import { kafka } from "../decorators";
import { RetryUtil, UtilBindings } from "../../util";
/**
 * Handles Kafka admin operations such as creating topics, partitions, and altering configurations.
 *
 * @class KafkaAdminHandler
 * @extends {BaseLogger}
 */
@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: KafkaBindings.ADMIN_HANDLER },
})
export class KafkaAdminHandler extends BaseLogger {
    topicRetries: number
    topicPartitionsRetries: number
    maxTopicRetries: number
    private isConnected: boolean = false;
    private connectionLock: Promise<void> | null = null;

    constructor(@inject(KafkaBindings.ADMIN) private kafkaAdmin: KafkaAdmin,
        @inject(KafkaBindings.TOPIC_JSON) private topicJson: TopicJson[],
        @inject(KafkaBindings.KAFKA_TOPIC_MANAGE_ENABLED) private topicManage: boolean,
        @inject(CGWBindings.CGW_ENABLED, { optional: true }) private CGW_ENABLED: boolean,
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,

    ) {
        super({ method: 'kafkaadmin', identifier: 'organization-group-' + process.env.NODE_ENV || 'Kafka' })
        this.kafkaAdmin.on('admin.connect', () => {
            this.isConnected = true;
            console.log('Kafka admin connected');
        });
        this.kafkaAdmin.on('admin.disconnect', () => {
            this.isConnected = false;
            console.log('Kafka admin disconnected');
        });
        this.topicRetries = 0
        this.topicPartitionsRetries = 0
        this.maxTopicRetries = 3
    }

    /**
     * Creates Kafka topics, partitions, and alters configurations.
     *
     * @returns {Promise<void>}
     * @memberof KafkaAdminHandler
     */
    @kafka.EnsureConnected('topicManage')
    async createKafkaTopics(): Promise<void> {
        return new Promise(async (resolve: Function, reject: Function) => {
            if (!this.topicManage) {
                this.warn('Kafka topic manage is disabled');
                return resolve();
            }
            let existing_topics = await this.kafkaAdmin.listTopics()
            console.log(existing_topics)
            let topicList: string[] = [];
            for (let [key, value] of Object.entries(KAFKA.TOPIC)) {
                if (key.includes('CLOUD_SDK_')) {
                    if (!this.CGW_ENABLED) {
                        topicList.push(value)
                    }
                } else if (key.includes('CGW_')) {
                    if (this.CGW_ENABLED && value == KAFKA.TOPIC.CGW_CNC_RES) {
                        topicList.push(value)
                    }
                } else {
                    topicList.push(value)
                }
            }
            console.log('defined topics\n', topicList)

            let alterConfigs = [];
            for (let each in topicList) {
                let topic_name = topicList[each]
                let topic_json: TopicJson | undefined = this.topicJson.find((item: TopicJson) => item.topic == topic_name);
                if (topic_json) {
                    if (existing_topics.includes(topic_name)) {
                        alterConfigs.push({ name: topic_name, type: ConfigResourceTypes.TOPIC, configEntries: topic_json.configEntries })
                    } else {
                        await this.createTopic(topic_json)
                    }
                }

            }
            if (alterConfigs.length) {
                await this.alterConfiguration(alterConfigs);

                await this.createKafkaPartitons(alterConfigs, topicList);
            }
            await this.kafkaAdmin.disconnect()
            resolve()

        })
    }
 

    @kafka.EnsureConnected()
    async describeGroups(groupIds: string[]): Promise<GroupDescriptions>{
        return this.kafkaAdmin.describeGroups(groupIds)
    }
    async disconnect(){
        if(this.isConnected){
            await this.kafkaAdmin.disconnect()
        }
    }
    /**
     * Creates Kafka topic partitions based on the configuration.
     *
     * @param {any} config
     * @returns {Promise<void>}
     * @memberof KafkaAdminHandler
     */
    createKafkaPartitons = async (config: any, topicList: string[]): Promise<void> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            let metaData = await this.fetchTopicMetadata(topicList)
            for (let meta of metaData) {
                let topic_json: TopicJson | undefined = this.topicJson.find((item: TopicJson) => item.topic == meta.name);
                if (topic_json) {
                    if (meta?.partitions?.length != parseInt(topic_json.numPartitions)) {
                        let topic_config_json = {
                            topic: meta.name,
                            count: parseInt(topic_json.numPartitions),
                        }
                        await this.createTopicPartition(topic_config_json)
                    }
                }

            }
            resolve()
        })
    }

    /**
     * Creates a Kafka topic.
     *
     * @param {any} topic_config_json
     * @memberof KafkaAdminHandler
     */
    createTopic = async (topic_config_json: any) => {
        this.info(`createTopics: ${JSON.stringify(topic_config_json)}`)
        await this.kafkaAdmin.createTopics({ waitForLeaders: true, topics: [topic_config_json] }).then((value: any) => {
            if (value) {
                this.info("Kafka Topic created successfully: " + topic_config_json.topic)
            } else {
                this.info("Unable to create kafka topic: " + topic_config_json.topic)
            }
        }).catch((e: any) => {
            console.error(topic_config_json.topic, ' ,', e)
            this.error("Error while creating kafka topic: " + topic_config_json.topic + ' ,' + e)
        });
    }

    /**
     * Creates Kafka topic partitions.
     *
     * @param {any} topic_config_json
     * @memberof KafkaAdminHandler
     */
    createTopicPartition = async (topic_config_json: any) => {
        await this.kafkaAdmin.createPartitions({ topicPartitions: [topic_config_json] }).then((value: any) => {
            this.info("Kafka Topic partition created successfully: " + topic_config_json.topic)
        }).catch((e: any) => { this.error("Error while creating kafka topic partition: " + e) });
    }

    /**
     * Alters Kafka topic configurations.
     *
     * @param {any} config
     * @memberof KafkaAdminHandler
     */
    alterConfiguration = async (config: any) => {
        await this.kafkaAdmin.alterConfigs({
            resources: config,
            validateOnly: false
        }).then((value: any) => {
            this.info("Kafka alter configuration success: " + JSON.stringify(value))
        }).catch((e: any) => {
            console.error('alterConfiguration, ', e);
            this.error("Error while alter configuration: " + e)
        });
    }

    /**
     * Fetches Kafka topic metadata.
     *
     * @param {string[]} topics
     * @returns {Promise<{ name: string, partitions: any[] }[]>}
     * @memberof KafkaAdminHandler
     */
    fetchTopicMetadata = async (topics: string[]) => {
        return new Promise<{ name: string, partitions: any[] }[]>(async (resolve, reject) => {
            await this.kafkaAdmin.fetchTopicMetadata({ topics }).then((value: any) => {
                resolve(value?.topics || []);
            }).catch((e: any) => {
                this.error("Error while creating kafka topic partition: " + e)
                resolve([])
            });
        })
    }
    /**
     * Delete Kafka groupIds.
     *
     * @param {string[]} groupIds
     * @returns {Promise<void>}
     * @memberof KafkaAdminHandler
     */
    @kafka.EnsureConnected()
    async deleteGroups(groupIds: string[]): Promise<void> {
        try {
            this.debug(`GroupIds: ${groupIds}`)
            if (!groupIds?.length) {
                return;
            }
            for (const groupId of groupIds) {
                try {
                    const result = await this.kafkaAdmin.deleteGroups([groupId]);
                    this.info(`Group [${groupId}] deleted successfully.`, result);
                } catch (err) {
                    this.error(`Error deleting group: [${groupId}] `, err);
                }
            }
            await this.disconnect();
        } catch (err) {
            this.error(`Error connecting with kafka: `, err);
        }
    }
        /**
     * Calculates consumer lag for a specific topic and consumer group.
     * This method assumes the admin client is already connected.
     * 
     * @param topic The Kafka topic
     * @param groupId The consumer group ID
     * @returns Array of lag information objects
     */
    @kafka.EnsureConnected()
    async getConsumerLag(topic: string, groupId: string) {
            try {
                this.info(`Fetching consumer lag for topic ${topic} and group ${groupId}`);
                
                const groupOffsets = await this.kafkaAdmin.fetchOffsets({
                    groupId: groupId,
                    topics: [topic],
                });
                
                const topicPartitions = await this.kafkaAdmin.fetchTopicMetadata({ topics: [topic] });
                
                const topicOffsets = await this.kafkaAdmin.fetchTopicOffsets(topic);
                
                const lagInfo = [];
                for (const topicData of topicPartitions.topics) {
                    for (const partitionData of topicData.partitions) {
                        const partitionId = partitionData.partitionId;
                        
                        const partitionOffset = topicOffsets.find(offset => offset.partition === partitionId);
                        if (!partitionOffset) {
                            this.warn(`No offset found for partition ${partitionId} of topic ${topic}`);
                            continue;
                        }
                        
                        const logEndOffset = partitionOffset.high;
                        
                        const consumerOffset = groupOffsets
                            .flatMap((offsetInfo) => offsetInfo.partitions.map(partition => ({
                                topic: offsetInfo.topic,
                                partition: partition.partition,
                                offset: partition.offset,
                            })))
                            .find(
                                (partitionInfo) =>
                                    partitionInfo.topic === topic && partitionInfo.partition === partitionId
                            )?.offset || '0';
                        
                        const lag = Math.max(0, parseInt(logEndOffset) - parseInt(consumerOffset));
                        lagInfo.push({
                            topic: topic,
                            partition: partitionId,
                            consumerOffset: consumerOffset,
                            logEndOffset: logEndOffset,
                            lag: lag,
                        });
                    }
                }
                
                this.debug(`Lag info for topic ${topic} and group ${groupId}:`, lagInfo);
                return lagInfo;
            } catch (error) {
                this.error(`Error fetching consumer lag for topic ${topic} and group ${groupId}:`, error);
                return [];
            } finally {
                await this.disconnect();
            }
    }
    @kafka.EnsureConnected()
    async getActiveConsumerGroupsForTopic(targetTopic: string) {
        try {
      
          // 1. List all consumer groups
          const { groups } = await this.kafkaAdmin.listGroups();
          const groupIds = groups.map(group => group.groupId);
      
          const activeGroupsForTopic = [];
      
          // 2. Describe each consumer group
          if (groupIds.length > 0) {
            const describedGroups = await this.kafkaAdmin.describeGroups(groupIds);
      
            // 3. Filter by topic
            for (const describedGroup of describedGroups.groups) {
                this.info(`Group ID: ${describedGroup.groupId}, State: ${describedGroup.state}`);
              // A group is "active" if it has members
              if (describedGroup.members && describedGroup.members.length > 0) {
                let consumesTargetTopic = false;
                for (const member of describedGroup.members) {
                  // memberAssignment is a Buffer, needs to be decoded
                  const assignment = AssignerProtocol.MemberMetadata.decode(member.memberMetadata);
                    this.info(`Group ID: ${describedGroup.groupId}, Member ID: ${member.memberId}, Client ID: ${member.clientId}, Host: ${member.clientHost}`);
                    this.info(`Group ID: ${describedGroup.groupId}, Assignment: ${JSON.stringify(assignment)}`);
                  if (assignment && assignment.topics) {
                    if (assignment.topics.includes(targetTopic)) {
                      consumesTargetTopic = true;
                      break; // Found the topic in this group's assignments
                    }
                  }
                }
      
                if (consumesTargetTopic) {
                  activeGroupsForTopic.push({
                    groupId: describedGroup.groupId,
                    state: describedGroup.state, // e.g., "Stable", "CompletingRebalance"
                    protocolType: describedGroup.protocolType,
                    members: describedGroup.members.map(member => ({
                      memberId: member.memberId,
                      clientId: member.clientId,
                      host: member.clientHost,
                      assignedTopics: AssignerProtocol.MemberMetadata.decode(member.memberMetadata as any)?.topics
                    }))
                  });
                }
              }
            }
          }
      
          if (activeGroupsForTopic.length > 0) {
            this.info(`Active Consumer Groups consuming from topic '${targetTopic}':`);
            activeGroupsForTopic.forEach(group => {
              this.info(`  Group ID: ${group.groupId}, State: ${group.state}`);
              group.members.forEach(member => {
                this.info(`    Member ID: ${member.memberId}, Client ID: ${member.clientId}, Host: ${member.host}`);
                for (const topic in member.assignedTopics) {
                  this.info(`      Assigned Topic: ${topic}, Partitions: [${member.assignedTopics[topic as any]}]`);
                }
              });
            });
          } else {
            this.info(`No active consumer groups found for topic '${targetTopic}'.`);
          }
      
          return activeGroupsForTopic;
      
        } catch (error) {
          this.error('Error fetching active Kafka groups:', error);
          return [];
        } finally {
          await this.disconnect();
        }
      }
      
    /**
     * Establishes a connection to the Kafka admin client.
     *
     * This method is idempotent, meaning it can be called multiple times
     * without causing issues. It returns a promise that resolves when the
     * connection is successfully established or rejects if there's an error.
     *
     * The connection is locked during the process to prevent concurrent
     * connection attempts. If a connection attempt is already in progress,
     * it returns the existing promise.
     *
     * @returns A promise that resolves when the connection is established.
     * @throws An error if the connection fails.
     */
    private async establishConnection(): Promise<void> {
        if (this.connectionLock) {
            return this.connectionLock;
        }

        this.connectionLock = new Promise(async (resolve, reject) => {
            try {
                await this.retryUtil.retry(async () => {
                    await this.kafkaAdmin.connect();
                }, {
                    maxRetry: 3,
                    waitingPeriodMS: [0, 3000, 5000],
                    tag: 'kafka-admin-connection',
                }
                );
                resolve();
            } catch (error) {
                console.error('Error connecting Kafka admin:', error);
                reject(error);
            } finally {
                this.connectionLock = null;
            }
        });

        return this.connectionLock;
    }
}
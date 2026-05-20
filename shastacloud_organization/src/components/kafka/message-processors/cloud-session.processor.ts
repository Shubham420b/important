import { BindingScope, config, Context, ContextTags, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { SessionBindings, SessionManager } from "../../session";
import { CGWBindings, CGWSitePartitionMap } from "../../cgw";
import { ReaderVenueRepository, VenueRepository } from "../../../repositories";
import { repository } from "@loopback/repository";
import { CacheBindings, OrgCache, VenueCache } from "../../cache";
import { Venue } from "../../../models/venue.model";

/**
 * It manages identity sessions by processing relevant Kafka messages to create, modify, or delete sessions.
 * By processing Kafka messages, it adds, updates, or deletes identity sessions.
 * It handles identity session lifecycle (creation, updates, and deletion) based on Kafka messages.
 */
@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.SESSION],
    config: { groupId: 'cloud-session' },
    fromBeginning: false,
    useRandomGroupId: true
})
export class CloudSessionProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(CGWBindings.CGW_PARTITION_MAP) 
        private cgwSitePartitionMap: CGWSitePartitionMap,
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @inject(CacheBindings.VENUE_CACHE)
        private venueCache: VenueCache,
    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                switch (category) {
                    case KAFKA.CATEGORY.REMOVE_SESSION:
                        this.removeSession(data, id);
                        break;
                    case KAFKA.CATEGORY.ADD_ON_SESSION:
                        this.addOnSession(data, id);
                        break;
                    case KAFKA.CATEGORY.DEL_ON_SESSION:
                        this.delOnSession(data, id);
                        break;
                    case KAFKA.CATEGORY.ATTACH_VENUE_SESSION:
                        this.attachVenueSession(data, id);
                        break;
                    case KAFKA.CATEGORY.DETACH_VENUE_SESSION:
                        this.detachVenueSession(data, id);
                        break;
                    case KAFKA.CATEGORY.DEL_ON_VENUE_SESSION:
                        this.delOnVenueSession(data, id);
                        break;
                    case KAFKA.CATEGORY.DEL_ON_ORG_SESSION:
                        await this.delOnOrgSession(data, id);
                        break;
                    default:
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
    /**
     * Removes the identity session associated with the given identity ID.
     *
     * @remarks
     * This function is responsible for deleting the identity session from the session management system.
     * It extracts the required data from the input parameters and calls the `delAll` method of the `SessionManager` service.
     *
     * @param data - The data object containing the identity ID.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     * @throws Will throw an error if the required data properties are missing in the `data` object.
     *
     */
    removeSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["identityId"]);
            this.sessionManager.delAll(requiredData.identityId || '');
        } catch (e) {
            this.error(`removeSession: [${identityId}] `,e);
        }
    }

    /**
     * Adds an identity session with the given organization and identity profile information.
     *
     * @remarks
     * This function is responsible for associating an identity with an organization and its profile information.
     * It extracts the required data from the input parameters and calls the `setOn` method of the `SessionManager` service.
     *
     * @param data - The data object containing the identityId, orgId, profile, allVenues, name, and defaultOrgId.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     * @throws Will throw an error if the required data properties are missing in the `data` object.
     *
     */
    addOnSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "profile", "allVenues", "name", "defaultOrgId"]);
            this.sessionManager.setOn(requiredData.identityId || '', { orgId: requiredData.orgId, name: requiredData?.name, defaultOrgId: requiredData?.defaultOrgId, allVenues: requiredData?.allVenues || false, profile: requiredData?.profile || {} });
        } catch (e) {
            this.error(`addOnSession: [${identityId}] `,e);
        }
    }

    
    /**
     * Deletes identity's sessions for a given organization as the identity has been removed from this organization.
     *
     * @remarks
     * This function is responsible for removing all sessions associated with a specific identity within a given organization.
     * It extracts the required data from the input parameters and calls the `delOn` method of the `SessionManager` service.
     *
     * @param data - The data object containing the identityId, orgId, and defaultOrgId.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     * @throws Will throw an error if the required data properties are missing in the `data` object.
     *
     */
    delOnSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "defaultOrgId"]);
            this.sessionManager.delOn(requiredData.identityId || '', { orgId: requiredData.orgId, defaultOrgId: requiredData?.defaultOrgId });
        } catch (e) {
            this.error(`delOnSession: [${identityId}] `,e);
        }
    }
    
    /**
     * Removes a venue from an identity's session that was previously accessible.
     *
     * This function is responsible for updating an identity's session by removing a specific venue.
     * It extracts the required data from the input parameters and calls the `detachVenue` method of the `SessionManager` service.
     *
     * @param data - The data object containing the identityId, orgId, and venueId.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     * @throws Will throw an error if the required data properties are missing in the `data` object.
     *
     */
    detachVenueSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "venueId"]);
            this.sessionManager.detachVenue(requiredData.identityId || '', requiredData);
        } catch (e) {
            this.error(`detachVenueSession: [${identityId}] `,e);
        }
    }
    
    /**
     * Adds a venue with venue-level permissions to an identity's session.
     *
     * @remarks
     * This function is responsible for associating a venue with venue level permissions to an identity's session.
     * It extracts the required data from the input parameters and calls the `attachVenue` method of the `SessionManager` service.
     *
     * @param data - The data object containing the identityId, orgId, venueId, and permissions.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     * @throws Will throw an error if the required data properties are missing in the `data` object.
     *
     */
    attachVenueSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "venueId", "permissions"]);
            this.sessionManager.attachVenue(requiredData.identityId || '', requiredData);
        } catch (e) {
            this.error(`attachVenueSession: [${identityId}] `,e);
        }
    }

    /**
     * On venue deletion, any associated identity session with 
     * access to that venue is updated to remove the venue.
     *
     * @param data - The data object containing the orgId and venueId.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     */
    delOnVenueSession(data: any, identityId: string = "unknown"): void {
        try {
            const requiredData = Util._objectWithProperties(data, ["orgId", "venueId"]);
            this.sessionManager.delOnVenue(requiredData?.venueId, requiredData?.orgId);
            this.cgwSitePartitionMap.delete(requiredData?.venueId);
            if (requiredData?.venueId) {
                this.venueCache.del(requiredData.venueId);
            }
        } catch (e) {
            this.error(`delOnVenueSession: [${identityId}] `,e);
        }
    }
    /**
     * On org deletion, any associated identity session with 
     * access to that org is updated to remove the org.
     *
     * @param data - The data object containing the orgId.
     * @param identityId - The unique identifier of the identity. Default value is "unknown".
     *
     * @returns {void}
     *
     */
    async delOnOrgSession(data: any, identityId: string = "unknown"): Promise<void> {
        try {
            const orgId = data["orgId"];
            if(!orgId){
                return;
            }
            this.sessionManager.delByOrg(orgId);
            this.orgCache.del(orgId);

            const venues:(Pick<Venue, 'venueId' | 'venueType'>)[] = await this.readerVenueRepository.find({where:{orgId: orgId, isActive: true}, fields: {venueId: true,venueType: true}});

            if(venues.length){
                for (const ven of venues) {
                    const venueId = ven.venueId;
                    const venueType = ven.venueType;
                    if (!venueId) continue;
                    
                    if(venueType === 1){
                        this.cgwSitePartitionMap.delete(venueId);
                    }
                    this.venueCache.del(venueId);
                }
            }
        } catch (e) {
            this.error(`delOnOrgSession: [${identityId}] `,e);
        }
    }
}

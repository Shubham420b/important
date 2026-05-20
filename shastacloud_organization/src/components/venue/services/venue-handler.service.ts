import {
    BindingScope,
    ContextTags,
    inject,
    injectable
} from "@loopback/core";
import { VenueBindings } from "../keys";
import { Venue, getVenueGroupName, getVenueGroupValue, getVenueTypeName, getVenueTypeValue } from "../../../models";
import { BaseLogger } from "../../../logging";
import { AuthenticationBindings } from "@loopback/authentication";
import { GoogleAPIHandler, UtilBindings } from "../../util";
import { repository } from "@loopback/repository";
import { ReaderVenueRepository, VenueRepository } from "../../../repositories";
import { EntityBindings, EntityHandler } from "../../entity";
import { KafkaBindings, KafkaProducerHandler } from "../../kafka";
import { VenueOptions } from "../types";
import { CacheBindings, OrgCache, VenueCache } from "../../cache";
import { APIClient, APIClientBindings } from "../../api-client";
import { CGWBindings } from "../../cgw/keys";
import { jobRepository } from "../../../repositories/job.repository";
import { OrgUtility } from "../../../services";
import { isError } from "util";


@injectable({ tags: { [ContextTags.KEY]: VenueBindings.VENUE_HANDLER }, scope: BindingScope.REQUEST })
export class VenueHandler extends BaseLogger {
    constructor(
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @repository(jobRepository)
        public jobRepository: jobRepository,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(UtilBindings.GOOGLE_API_HANDLER) private googleAPI: GoogleAPIHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
        @inject(CacheBindings.ORG_CACHE) orgCache: OrgCache,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(CGWBindings.CGW_ENABLED, { optional: true }) private CGW_ENABLED: boolean,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }
    constructError = (error: { statusCode?: number, message?: string, errorCode?: number }) => {
        return {
            statusCode: error?.statusCode || 500,
            message: error?.message || ErrorMessage.SOMETHING_WENT_WRONG,
            code: error?.errorCode || ErrorCode.SOMETHING_WENT_WRONG
        }
    }
    verifyEntity = async (orgId?: number, venueId?: number, checkResource: boolean = false) => {
        await this.orgutil.verifyParent(orgId!, checkResource);
        this.orgutil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })
        return true;
    }

    processVenueDuplication = async (job?: any, sourceVenueId?: number, orgId?: number, payload?: any, orgCache?: any) => {
        const createdVenueIds: number[] = [];
        const { jobId, initiatedBy, action } = job;
        const idMap = new Map<number, number>();   // oldVenueId → newVenueId
        let destSiteId;
        let isError;
        let errorMessage;
        try {
            const venuesTree: any = await this.venueRepository.execute(
                `SELECT venue_id AS "venueId",
        tip_venue_id AS "tipVenueId",
        leaf_node AS "leafNode",
        level,
        name AS "venueName",
        is_active AS "isActive",
        venue_address AS "venueAddress",
        shipping_address AS "shippingAddress",
        radius_location AS "radiusLocation",
        infrastructure_count AS "infrastructureCount",
        switch_count AS "switchCount",
        venue_type AS "venueType",
        vstack,
        state,
        parent_venue_id AS "parentVenueId",
        org_id AS "orgId",
        reason,
        site_id AS "siteId",
        exclude_billing AS "excludeBilling",
        time_zone AS "timeZone",
        venue_notes AS "venueNotes",
        passpoint
        FROM "Venue" WHERE is_active = true AND site_id = $1 ORDER BY level ASC, venue_id ASC`,
                [sourceVenueId],
            );

            if (!venuesTree.length) {
                this.debug(`duplicateVenue: Error: No active venue found:`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                );
            }

            const duplicatedVenues: any[] = [];
            const counters = { venues: { success: 0, failed: 0, total: venuesTree.length } };
            await this.jobRepository.updateById(jobId, {
                updatedAt: new Date(),
                counter: counters,
            });
            const resultVenues: any[] = [];
            const org = await orgCache.get(orgId)


            // Duplicate each venue
            for (const v of venuesTree) {
                try {
                    const jobDetails = await this.jobRepository.execute(
                        `SELECT * FROM "job" WHERE job_id = $1`,
                        [jobId],
                    )
                    const jobInfo = jobDetails[0];
                    if (jobInfo && jobInfo.status == 'failed') {
                        break;
                    }
                    const oldVenueId = v.venueId;
                    const oldParentId = v.parentVenueId;
                    let newParentVenueId = null;

                    if (!oldParentId || oldParentId === sourceVenueId) {
                        newParentVenueId = destSiteId ?? null;
                   } else {
                        newParentVenueId = idMap.get(oldParentId);
                   }
                   const isRoot = v.venueId === sourceVenueId;
                   const newVenuePayload: any = {
                    orgId: orgId,
                    parentVenueId: newParentVenueId ?? null,
                    venueName: isRoot ? payload?.venueName : v.venueName,
                    venueAddress: payload?.venueAddress ?? v.venueAddress,
                    state: payload?.state ?? undefined,
                    reason: payload?.reason ?? undefined,
                    venueNotes: payload?.venueNotes ?? undefined,
                    venueType: v.venueType,
                    vstack: payload?.vstack ?? v.vstack,
                    passpoint: payload?.passpoint && payload.passpoint !== null ? {
                        venue_group: getVenueGroupValue(payload.passpoint?.venue_group),
                        venue_type: getVenueTypeValue(payload.passpoint?.venue_type)
                    } : v.passpoint
                   };
                    const data: any = await this.createVenue(newVenuePayload, {
                        org, verifyEntity: this.verifyEntity,
                        schedulePermission: this.currentUser.systemPermission?.includes(PERMISSION.SCHEDULE.MANAGE),
                        duplicateOptions: {
                            ...payload.duplicateOptions,
                            sourceVenueId: v.venueId,
                            jobId,
                            action 
                        }
                    });
                    if (!destSiteId) {
                        destSiteId = data?.venueId;
                        await this.jobRepository.updateById(jobId, {
                            metadata: {
                                destSiteId,
                            }
                        });
                    }
                    createdVenueIds.push(data?.venueId);
                    idMap.set(oldVenueId, data.venueId);
                    resultVenues.push(data);
                    counters.venues.success++;
                }
                catch (error) {
                    errorMessage = Util.extractErrorMessage(error);
                    isError = true;
                    counters.venues.failed++;
                    break; // stop processing further venues
                }
            }

        } catch (error) {
            errorMessage = Util.extractErrorMessage(error);
            isError = true;

        }

        if (isError) {
            const { identityId } = (job.initiatedBy || {}) as any;
                let body: any = {
                    status: 'failed',
                    jobId,
                    errorMessage,
                    action,
                    counter: {
                        venues: {
                            success: 0,
                            failed: 1,
                        }
                    }
                }

                this.producer.send(
                    KAFKA.TOPIC.CLOUD_JOB,
                    identityId,
                    [{
                        key: jobId || '',
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.CLOUD_JOB_UPDATE,
                                data: body
                            }
                        })
                    }]
                );

            
        }
    }

    createVenue(venue: any, options?: VenueOptions): Promise<Venue> {
        return new Promise(async (resolve, reject) => {
            const { identityId } = this.currentUser;
            const entityOptions = { identityId: identityId }
            const { addressCache, verifyEntity, schedulePermission, duplicateOptions } = options || {};
            try {

                this.info(`createVenue: Request Body: ${JSON.stringify(venue)}`);
                if (!venue) {
                    this.debug(`createVenue: Error: No body sent`);
                    return reject(this.constructError({ statusCode: 400, message: ErrorMessage.BODY_NOT_SENT, errorCode: ErrorCode.BODY_NOT_SENT }));
                }
                //Remove this line when integrated with vstack feature.
                venue.vstack = venue.vstack ?? false;
                if (venue.venueName) {
                    const venueName = Util.validatVenueName(venue.venueName);
                    if (!venueName) {
                        this.debug(`createVenue: Error: Venue Name should have all special characters`);
                        return reject(this.constructError({ statusCode: 422, message: ErrorMessage.ORGANIZATION_NAME_VALID, errorCode: ErrorCode.ORGANIZATION_NAME_VALID }));
                    }
                }
                if (venue?.state) {
                    if ((venue?.state == CONSTANT.STATE.VENUE.DISABLED)) {
                        if (!venue?.reason) {
                            this.debug(`createVenue: Error: Reason not sent`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.REASON_NOT_SENT, errorCode: ErrorCode.REASON_NOT_SENT }));
                        }
                    } else {
                        delete venue.reason
                    }
                }
                if (!this.currentUser.allVenues) {
                    this.debug(`createVenue: Custom venue creation is not allowed as allVenues is false`);
                    return reject(this.constructError({ statusCode: 403, message: ErrorMessage.CUSTOM_VENUE_CREATION, errorCode: ErrorCode.CUSTOM_VENUE_CREATION }));
                }

                if (venue.venueName)
                    venue.venueName = venue.venueName.replace(/\s\s+/g, " ");

                if (venue && !venue.venueType) {
                    venue.venueType = venue.parentVenueId ? 2 : 1;
                }
                const venueExists = (
                    await this.venueRepository.execute(
                        `SELECT EXISTS (
                         SELECT 1 FROM "Venue"
                         WHERE is_active = true
                           AND org_id = $1
                           AND name = $2
                           and ${venue.parentVenueId ? `parent_venue_id = ${venue.parentVenueId}` : 'parent_venue_id is null'}
                         LIMIT 1
                       )`,
                        [venue.orgId, venue.venueName]
                    )
                )[0].exists;
                if (venueExists) {
                    this.debug(`createVenue: Error: Venue name already exists:`, venue.venueName);
                    return reject(
                        this.constructError({
                            statusCode: 400,
                            message: ErrorMessage.VENUE_NAME_ALREADY_EXISTS,
                            errorCode: ErrorCode.VENUE_NAME_ALREADY_EXISTS,
                        })
                    );
                }

                let otherPayload: any = {};
                if (venue.venueNotes !== undefined) {
                    otherPayload.venueNotes = venue.venueNotes;
                }
                if(venue.passpoint !== undefined && venue.passpoint !== null){ 
                    // Convert passpoint from strings to numbers
                    venue.passpoint = {
                        venue_group: getVenueGroupValue(venue.passpoint?.venue_group),
                        venue_type: getVenueTypeValue(venue.passpoint?.venue_type)
                    };
                    otherPayload.passpoint = venue.passpoint;
                }
                if (venue.firmwareVersion) {
                    if (!schedulePermission) {
                        this.debug(`createVenue: Error: Schedule permission not allowed`);
                        return reject(this.constructError({ statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, errorCode: ErrorCode.NOT_AUTHORIZED }));
                    }
                    //validate the firmware version
                    const firmwareValidation = await this.apiClient.interMicroServiceCall({
                        method: 'GET',
                        url: `${process.env.FIRMWARE_URL}/firmware/version/${venue.firmwareVersion}/validate?orgId=${venue.orgId}`
                    })
                    if (!firmwareValidation.error) {
                        this.debug(`createVenue: Firmware version validated: ${venue.firmwareVersion}`);
                        otherPayload.firmwareVersion = venue.firmwareVersion;
                        delete venue.firmwareVersion;
                    } else {
                        this.debug(`createVenue: Firmware version validation failed: ${venue.firmwareVersion} Error:`, firmwareValidation.error);
                        return reject(firmwareValidation.error);
                    }
                }
                if (venue.parentVenueId != undefined && venue.parentVenueId == 0) {
                    venue = Util._objectWithoutProperties(venue, ["parentVenueId"]);
                }
                if (venue.venueAddress) {
                    venue.venueAddress = Util.convertMultipleSpace(venue.venueAddress);
                    if (addressCache && addressCache.get(venue.venueAddress.addressLine)) {
                        const cachedVenueAddress = addressCache.get(venue.venueAddress.addressLine);
                        if (cachedVenueAddress) {
                            otherPayload.country = cachedVenueAddress.country;
                            otherPayload.timeZone = cachedVenueAddress.timeZone;
                            venue.timeZone = cachedVenueAddress.timeZone;
                            venue.country = cachedVenueAddress.country;
                            venue.venueAddress = {
                                ...venue.venueAddress,
                                latitude: cachedVenueAddress.latitude,
                                longitude: cachedVenueAddress.longitude,
                            };
                        }
                    } else {
                        const addressResult = await this.googleAPI.describeAddress(venue.venueAddress?.addressLine, ['latitude', 'longitude', 'country', 'timeZone'])
                        if (!addressResult) {
                            this.debug(`createVenue: Google API returned null/undefined result for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else if (!addressResult?.country) {
                            this.debug(`createVenue: Google API failed to retrieve country information for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else if (!addressResult?.timeZone) {
                            this.debug(`createVenue: Google API failed to retrieve timeZone information for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else {
                            otherPayload.country = addressResult.country;
                            otherPayload.timeZone = addressResult.timeZone;
                            venue.timeZone = addressResult.timeZone;
                            venue.country = addressResult.country;
                            venue.venueAddress = { ...venue.venueAddress, latitude: addressResult.latitude, longitude: addressResult.longitude }
                            if (addressCache) {
                                addressCache.set(venue.venueAddress.addressLine, {
                                    latitude: addressResult.latitude!,
                                    longitude: addressResult.longitude!,
                                    country: addressResult.country,
                                    timeZone: addressResult.timeZone!,
                                });
                            }
                        }
                    }
                }
                if (venue.shippingAddress) {
                    venue.shippingAddress = Util.convertMultipleSpace(venue.shippingAddress);
                }
                if (!venue.radiusLocation) {
                    venue.radiusLocation = venue.venueAddress.addressLine;
                }
                if (verifyEntity instanceof Function) {
                    this.debug(`createVenue: verifying entity with orgId: ${venue?.orgId}, venueId: ${venue?.parentVenueId}`);
                    await verifyEntity(venue?.orgId, venue?.parentVenueId, true);
                    this.debug(`createVenue: verified entity with orgId: ${venue?.orgId}, venueId: ${venue?.parentVenueId}`);
                }
                const org = options?.org ?? (await this.venueRepository.execute(`select org_id as "orgId", tip_entity_id as "tipEntityId", org_type_id as "orgTypeId" from "Organization" where org_id = ${venue.orgId} and is_active = true`))[0]
                if (!org) {
                    this.debug(`createVenue: No organization found with org id ${venue.orgId}`);
                    return reject(this.constructError({ statusCode: 404, message: ErrorMessage.ORGANIZATION_NOT_FOUND, errorCode: ErrorCode.ORGANIZATION_NOT_FOUND }));
                }
                let venueCreationOnDb = false;
                if (venue.parentVenueId) {
                    const parentVenue: any = await this.venueRepository.findOne({ where: { venueId: venue.parentVenueId, isActive: true } });
                    if (!parentVenue) {
                        this.debug(`createVenue: Parent venue not found, parent venue id ${venue.parentVenueId}`);
                        return reject(this.constructError({ statusCode: 404, message: ErrorMessage.PARENT_VENUE_NOT_FOUND, errorCode: ErrorCode.PARENT_VENUE_NOT_FOUND }));
                    }

                    if (parentVenue?.orgId != venue.orgId) {
                        this.debug(`createVenue: Parent venue does not belong to the given organization, current org id ${venue.orgId}, parent venue org id ${parentVenue?.orgId}`);
                        return reject(this.constructError({ statusCode: 400, message: ErrorMessage.VENUE_NOT_BELONGS_TO_ORG, errorCode: ErrorCode.VENUE_NOT_BELONGS_TO_ORG }));
                    }

                    venue.vstack = parentVenue.vstack ?? false;

                    if (!venue?.venueType) {
                        venue.venueType = 2;
                    } else if (venue.venueType != 2) {
                        this.debug(`createVenue: Child venue of this type cannot be created for the given parent venue, venue type:`, venue.venueType);
                        return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_VENUE_TYPE, errorCode: ErrorCode.INVALID_VENUE_TYPE }));
                    }


                    if (parentVenue?.level >= 5) {
                        this.debug(`createVenue: Max hierarchy Level reached, maxLevel: 5, current parent level: ${parentVenue?.level}`);
                        return reject(this.constructError({ statusCode: 405, message: ErrorMessage.MAXIMUM_VENUE_LEVEL, errorCode: ErrorCode.MAXIMUM_VENUE_LEVEL }));
                    }
                    venue.level = parentVenue?.level + 1;
                    venue.siteId = parentVenue?.siteId

                    let tipVenueCreated = false;
                    const res2 = await this.entityHandler.createVenue({
                        id: venue.parentVenueId,
                        name: venue.venueName,
                        venueType: venue.venueType,
                        parent: org.tipEntityId,
                        orgId: venue.orgId
                    }, entityOptions);


                    if (res2.error) {
                        this.error(`createVenue: tipApi CreateVenue error: `, res2?.error);
                        return reject(Util.getTipError(res2.error));
                    }
                    tipVenueCreated = !this.CGW_ENABLED;
                    venue.tipVenueId = !this.CGW_ENABLED ? res2.data?.id : undefined;
                    try {

                        this.info('createVenue: Creating venue in database');
                        this.debug(`createVenue: venue payload: ${JSON.stringify(venue)}`);

                        const newvenue = await this.venueRepository.create(venue);
                        venueCreationOnDb = true;
                        venue.venueId = newvenue.venueId;
                        this.info('createVenue: Venue created in database');

                        const parentPath = [...parentVenue?.parentPath, parentVenue?.venueId];
                         await Promise.all([
                            this.venueRepository.execute(`update "Venue" set parent_path = $1 where venue_id = $2`, [`{${parentPath.join(',')}}`, newvenue.venueId]),this.venueRepository.execute('update "Venue" set leaf_node = false where venue_id = $1 and leaf_node = true', [venue.parentVenueId])
                        ])

                        const kafkaPartitionKey = venue.siteId + '';
                        await this.producer.send(
                            KAFKA.TOPIC.VENUE_TOPIC,
                            identityId,
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: identityId,
                                    message: {
                                        category: KAFKA.CATEGORY.CREATE_VENUE,
                                        data: {
                                            orgId: venue.orgId,
                                            venueId: newvenue.venueId,
                                            tipVenueId: venue.tipVenueId,
                                            siteId: venue.siteId,
                                            venueName: venue.venueName,
                                            venueAddress: venue.venueAddress,
                                            leafNode: newvenue.leafNode,
                                            parentVenueId: venue.parentVenueId,
                                            radiusLocation: venue.radiusLocation,
                                            createdAt: venue.createdAt,
                                            venueType: venue.venueType,
                                            state: newvenue.state,
                                            reason: newvenue?.reason,
                                            vstack: newvenue?.vstack,
                                            parentPath: parentPath,
                                            orgTypeId: org.orgTypeId,
                                            duplicateOptions: duplicateOptions,
                                            ...otherPayload
                                        }
                                    }

                                })
                            }]
                        );
                        const data = Util._objectWithoutProperties(newvenue, [
                            "isActive",
                            "tipVenueId",
                        ]);
                        this.debug(`createVenue: venue response: ${JSON.stringify(data)}`);

                        this.info('createVenue: new venue created, venueId:', data.venueId);
                        return resolve(data);
                    } catch (e) {
                        this.error(`createVenue: Error:`, e);
                        if (venueCreationOnDb) {
                            this.venueRepository.deleteById(venue.venueId);
                            this.info(`createVenue: Deleted venue from database`);
                        }
                        if (tipVenueCreated) {
                            this.entityHandler.deleteVenue({ id: venue.tipVenueId, venueType: venue.venueType }, entityOptions);
                            this.info(`createVenue: Deleted venue from tip`);
                        }
                        reject(e);
                    }
                } else {

                    if (!venue.venueType) {
                        venue.venueType = 1;
                    }

                    if (venue.venueType != 1) {
                        this.debug(`createVenue: Top level venue must be site only, received venue type:`, venue.venueType);
                        return reject(this.constructError({ statusCode: 405, message: ErrorMessage.TOP_LEVEL_MUST_BE_SITE, errorCode: ErrorCode.TOP_LEVEL_MUST_BE_SITE }));
                    }
                    let tipVenueCreated = false;
                    try {

                        this.info('createVenue: creating venue in database');
                        this.debug(`createVenue: venue payload: ${JSON.stringify(venue)}`);
                        const newvenue = await this.venueRepository.create(venue);
                        venueCreationOnDb = true;
                        this.info('createVenue: venue created in database');
                        venue.venueId = newvenue.venueId;
                        venue.siteId = newvenue.venueId;
                        newvenue.siteId = newvenue.venueId!;

                        this.info('createVenue: creating venue at tip');
                        const tipVenuePayload = {
                            id: newvenue.venueId,
                            venueType: newvenue.venueType,
                            name: venue.venueName,
                            parent: org.tipEntityId,
                            orgId: venue.orgId
                        }
                        this.debug(`createVenue: tip venue payload: ${JSON.stringify(tipVenuePayload)}`);
                        const res2 = await this.entityHandler.createVenue(tipVenuePayload, entityOptions);

                        if (res2.error) {
                            this.error(`createVenue: tipApi CreateVenue error: `, res2?.error);
                            await this.venueRepository.deleteById(newvenue.venueId);
                            return reject(Util.getTipError(res2.error));
                        }
                        this.info('createVenue: created venue at tip');
                        tipVenueCreated = true;
                        venue.tipVenueId = !this.CGW_ENABLED ? res2.data?.id : undefined;
                        const _toUpdateData = Util._objectWithoutUndefined({ siteId: venue.siteId, tipVenueId: venue.tipVenueId }, ['siteId', 'tipVenueId']);

                        this.info('createVenue: updating siteId and tipVenueId in database');
                        await this.venueRepository.updateById(newvenue.venueId, _toUpdateData)
                        this.info('createVenue: siteId and tipVenueId updated in database');
                        const kafkaPartitionKey = venue.siteId + '';
                        await this.producer.send(
                            KAFKA.TOPIC.VENUE_TOPIC,
                            identityId,
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: identityId,
                                    message: {
                                        category: KAFKA.CATEGORY.CREATE_VENUE,
                                        data: {
                                            siteId: venue.siteId,
                                            tipVenueId: venue.tipVenueId,
                                            orgId: venue.orgId,
                                            venueId: newvenue.venueId,
                                            venueName: venue.venueName,
                                            venueAddress: venue.venueAddress,
                                            leafNode: newvenue.leafNode,
                                            radiusLocation: venue.radiusLocation,
                                            createdAt: venue.createdAt,
                                            venueType: venue.venueType,
                                            state: newvenue.state,
                                            reason: newvenue?.reason,
                                            parentPath: [],
                                            orgTypeId: org.orgTypeId,
                                            vstack: newvenue.vstack,
                                            duplicateOptions: duplicateOptions,
                                            ..._toUpdateData,
                                            ...otherPayload
                                        }
                                    }
                                })
                            }]
                        );
                        const data = Util._objectWithoutProperties(newvenue, [
                            "isActive",
                            "tipVenueId",
                        ]);
                        if (data && data.passpoint && data.passpoint !== null) {
                            (data.passpoint as any) = {
                                venue_group: getVenueGroupName(data.passpoint?.venue_group!),
                                venue_type: getVenueTypeName(data.passpoint?.venue_type!)
                            };
                        }
                        this.debug(`createVenue: venue response: ${JSON.stringify(data)}`);
                        this.info('createVenue: new venue created, venueId:', data.venueId);
                        return resolve(data);
                    } catch (e) {
                        this.error(`createVenue: Error: `, e);
                        if (venueCreationOnDb) {
                            this.venueRepository.deleteById(venue.venueId);
                            this.info(`createVenue: Deleted venue from database`);
                        }
                        if (tipVenueCreated) {
                            this.entityHandler.deleteVenue({ id: !this.CGW_ENABLED ? venue.tipVenueId : venue.siteId }, entityOptions);
                            this.info(`createVenue: Deleted venue from tip`);
                        }
                        return reject(e);
                    }
                }

            } catch (e) {
                this.error(`createVenue: Error: `, e);
                reject(e);
            }
        });
    }

    updateVenue(id: number, venue: any, options?: VenueOptions): Promise<Venue> {
        return new Promise(async (resolve, reject) => {
            const { identityId } = this.currentUser;
            const entityOptions = { identityId: identityId }
            const { verifyEntity } = options || {};
            try {
                this.info(`updateVenue: Request Body: ${JSON.stringify(venue)}`);
                if (!venue || Object.keys(venue).length == 0) {
                    this.debug(`updateVenue: No body sent`);
                    return reject(this.constructError({ statusCode: 400, message: ErrorMessage.BODY_NOT_SENT, errorCode: ErrorCode.BODY_NOT_SENT }));
                }
                if (venue.venueName) {
                    const venueName = Util.validatVenueName(venue.venueName);
                    if (!venueName) {
                        this.debug(`updateVenue: Error: Venue Name should have all special characters`);
                        return reject(this.constructError({ statusCode: 422, message: ErrorMessage.ORGANIZATION_NAME_VALID, errorCode: ErrorCode.ORGANIZATION_NAME_VALID }));
                    }
                    venue.venueName = venue.venueName.replace(/\s\s+/g, " ");
                }

                if (!this.currentUser.isShastaAdmin) {
                    delete venue.excludeBilling
                }
                if (!(this.currentUser.isShastaAdmin || this.currentUser.isMSPAdmin)) {
                    delete venue.alarmNotifications
                    delete venue.recipients
                } else if (venue.recipients) {
                    const recipientList = venue.recipients?.split(',')
                    if (recipientList.length) {
                        const emailValidationStatus = recipientList.reduce((acc: boolean, it: string) => {
                            if (!Util.emailVerify.value.test(it.trim())) {
                                this.debug(`updateVenue: Venue Recipients email ${it.trim()} is invalid`);
                                acc = false;
                            }
                            return acc;
                        }, true);
                        if (!emailValidationStatus) {
                            return reject(this.constructError({ statusCode: 422, message: ErrorMessage.INVALID_EMAIL, errorCode: ErrorCode.INVALID_EMAIL }));
                        }
                        venue.recipients = Array.from(new Set(recipientList.map((it: any) => it.toLowerCase()?.trim()))).join(',');
                    }
                }
                const venueDetails: any = await this.venueRepository.findOne({
                    where: { venueId: id, isActive: true },
                    fields: ["orgId", "state", "tipVenueId", "venueName", "venueAddress", "shippingAddress", "venueType", "siteId", "parentVenueId", "venueNotes", "passpoint"],
                });

                if (!venueDetails) {
                    this.debug(`updateVenue: No venue: ${id} found`);
                    return reject(this.constructError({ statusCode: 404, message: ErrorMessage.VENUE_NOT_FOUND, errorCode: ErrorCode.VENUE_NOT_FOUND }));
                }
                if (verifyEntity instanceof Function) {
                    this.debug(`updateVenue: verifying entity with orgId: ${venueDetails?.orgId}, venueId: ${id}`);
                    await verifyEntity(venueDetails?.orgId, id);
                    this.debug(`updateVenue: verified entity with orgId: ${venueDetails?.orgId}, venueId: ${id}`);
                }
                // await this.orgutil.verifyParent(venueDetails?.orgId);
                // this.orgutil.verifyVenueLevel({ venueId: id, sessionId: venueDetails.orgId })

                if (venue.venueName) {
                    if (venueDetails.venueName != venue.venueName) {
                        const venueExists = (
                            await this.venueRepository.execute(
                                `SELECT EXISTS (
                             SELECT 1 FROM "Venue"
                             WHERE is_active = true
                               AND org_id = $1
                               AND name = $2
                               and ${venueDetails.parentVenueId ? `parent_venue_id = ${venueDetails.parentVenueId}` : 'parent_venue_id is null'}
                               
                             LIMIT 1
                           )`,
                                [venueDetails?.orgId, venue.venueName]
                            )
                        )[0].exists;
                        if (venueExists) {
                            this.debug(`createVenue: Error: Venue name already exists:`, venue.venueName);
                            return reject(
                                this.constructError({
                                    statusCode: 400,
                                    message: ErrorMessage.VENUE_NAME_ALREADY_EXISTS,
                                    errorCode: ErrorCode.VENUE_NAME_ALREADY_EXISTS,
                                })
                            );
                        }


                        const res2 = await this.entityHandler.updateVenue(
                            { id: venueDetails?.tipVenueId ?? "", name: venue.venueName }, entityOptions
                        );
                        if (res2.error) {
                            this.error(`updateVenue: tipApi updateVenue error: `, res2?.error);
                            return reject(Util.getTipError(res2.error));
                        }
                    }
                }
                let otherPayload: any = {}
                if (venue.venueNotes !== undefined && venue.venueNotes !== venueDetails.venueNotes) {
                    otherPayload.venueNotes = venue.venueNotes;
                }
                if (venue.passpoint !== undefined && venue.passpoint !== null) {
                    // Convert passpoint from strings to numbers
                    venue.passpoint = {
                        venue_group: getVenueGroupValue(venue.passpoint?.venue_group),
                        venue_type: getVenueTypeValue(venue.passpoint?.venue_type)
                    };
                    const isPasspointChanged = 
                        venue.passpoint.venue_group !== venueDetails.passpoint?.venue_group ||
                        venue.passpoint.venue_type !== venueDetails.passpoint?.venue_type;
                    
                    if (isPasspointChanged) {
                        otherPayload.passpoint = venue.passpoint;
                    }
                }
                if (venue.excludeBilling != undefined) {
                    otherPayload.excludeBilling = venue.excludeBilling
                }
                if (venue.venueAddress) {
                    venue.venueAddress = Util.convertMultipleSpace(venue.venueAddress);

                    if (venue.venueAddress.addressLine != venueDetails?.venueAddress?.addressLine) {
                        const addressResult = await this.googleAPI.describeAddress(venue.venueAddress?.addressLine, ['latitude', 'longitude', 'country', 'timeZone'])

                        if (!addressResult) {
                            this.debug(`updateVenue: Google API returned null/undefined result for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else if (!addressResult?.country) {
                            this.debug(`updateVenue: Google API failed to retrieve country information for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else if (!addressResult?.timeZone) {
                            this.debug(`updateVenue: Google API failed to retrieve timeZone information for addressLine: ${venue.venueAddress?.addressLine}`);
                            return reject(this.constructError({ statusCode: 400, message: ErrorMessage.INVALID_ADDRESS, errorCode: ErrorCode.INVALID_ADDRESS }));
                        } else {
                            otherPayload.country = addressResult.country;
                            otherPayload.timeZone = addressResult.timeZone;
                            venue.timeZone = addressResult.timeZone;
                            venue.country = addressResult.country;
                            venue.venueAddress = { ...venue.venueAddress, latitude: addressResult.latitude, longitude: addressResult.longitude }
                        }
                    }
                }
                if (venue.shippingAddress) {
                    venue.shippingAddress = Util.convertMultipleSpace(venue.shippingAddress);
                }
                venue.updatedAt = new Date();
                if (venue?.state) {
                    if ((venue?.state == CONSTANT.STATE.VENUE.DISABLED && !venue?.reason)) {
                        this.debug(`updateVenue: Error: Reason not sent`);
                        return reject(this.constructError({ statusCode: 400, message: ErrorMessage.REASON_NOT_SENT, errorCode: ErrorCode.REASON_NOT_SENT }));
                    } else if (venue?.state != CONSTANT.STATE.VENUE.DISABLED) {
                        venue.reason = '';
                    }
                } else if (venue?.reason) {
                    if (venueDetails.state != CONSTANT.STATE.VENUE.DISABLED)
                        delete venue.reason;
                }
                try {
                    this.info('updateVenue: updating venue in database');
                    this.debug(`updateVenue: venueId: ${id}, venue payload: ${JSON.stringify(venue)}`);
                    await this.venueRepository.updateById(id, venue);
                    this.info('updateVenue: updated venue in database');
                    let address: any = venue?.venueAddress;

                    if (venue?.state) {
                        otherPayload.state = venue.state
                        if (venue?.state == CONSTANT.STATE.VENUE.DISABLED) {
                            otherPayload.reason = venue?.reason
                        } else {
                            otherPayload.reason = '';
                        }
                    }
                    if (venue?.alarmNotifications != undefined) {
                        otherPayload.alarmNotifications = venue?.alarmNotifications
                    }
                    const kafkaPartitionKey = venueDetails.siteId + '';
                    await this.producer.send(
                        KAFKA.TOPIC.VENUE_TOPIC,
                        identityId,
                        [{
                            key: kafkaPartitionKey,
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.UPDATE_VENUE,
                                    data: {
                                        venueId: id,
                                        venueName: venue.venueName,
                                        venueAddress: venue.venueAddress,
                                        radiusLocation: venue?.radiusLocation ?? (address?.addressLine ?? venueDetails?.radiusLocation),
                                        ...otherPayload,
                                    }
                                }

                            })
                        }]
                    );
                    //Produce update venue message
                    const data = await this.venueRepository.findById(id, {
                        fields: { isActive: false, tipVenueId: false },
                    });

                    if (data && data.passpoint && data.passpoint !== null) {
                        (data.passpoint as any) = {
                            venue_group: getVenueGroupName(data.passpoint?.venue_group!),
                            venue_type: getVenueTypeName(data.passpoint?.venue_type!)
                        };
                    }
                    this.debug(`updateVenue: venue response: ${JSON.stringify(data)}`);
                    this.info('updateVenue: updated venue successfully, venueId:', data.venueId);
                    resolve(data);
                } catch (e) {
                    this.error(`updateVenue: Error: `, e);
                    if (venue.venueName && venueDetails.venueName != venue.venueName) {
                        this.entityHandler.updateVenue(
                            { id: venueDetails?.tipVenueId ?? "", name: venueDetails?.venueName }, entityOptions
                        );
                        this.info(`updateVenue: Reverting venue name from tip`);
                    }

                    reject(e);
                }
            } catch (e) {
                this.error(`updateVenue: Error: `, e);
                reject(e);
            }
        })
    }
    deleteVenue(id: number, options?: VenueOptions): Promise<void> {
        return new Promise(async (resolve, reject) => {
            const { identityId } = this.currentUser;
            const entityOptions = { identityId: identityId }
            const { verifyEntity, hardDelete = false, duplicateOptions } = options || {};
            try {
                this.info(`deleteVenue: Request venueId: ${id}`);
                const venueDetails = (await this.venueRepository.execute(`select venue_id as "venueId",org_id as "orgId",tip_venue_id as "tipVenueId", parent_venue_id as "parentVenueId", exists(select venue_id from "Venue" where parent_venue_id = ${id} and is_active = true) as "subVenues", site_id as "siteId", parent_path as "parentPath" from "Venue" where is_active = true and venue_id = ${id}`))[0];

                if (!venueDetails) {
                    this.debug(`deleteVenue: No Venue found with id: ${id}`);
                    return reject(this.constructError({ statusCode: 404, message: ErrorMessage.VENUE_NOT_FOUND, errorCode: ErrorCode.VENUE_NOT_FOUND }));
                } else if (venueDetails.subVenues) {
                    this.debug(`deleteVenue: SubVenue exists`);
                    return reject(this.constructError({ statusCode: 405, message: ErrorMessage.CHILD_VENUE_EXISTS, errorCode: ErrorCode.CHILD_VENUE_EXISTS }));
                }
                if (verifyEntity instanceof Function) {
                    this.debug(`deleteVenue: verifying entity with orgId: ${venueDetails?.orgId}, venueId: ${id}`);
                    await verifyEntity(venueDetails?.orgId, id);
                    this.debug(`deleteVenue: verified entity with orgId: ${venueDetails?.orgId}, venueId: ${id}`);
                }

                const parentPath: any = venueDetails?.parentPath || [];
                this.debug('deleteVenue: parent path:', parentPath);

                if (hardDelete) {
                    this.info('deleteVenue: hard deleting venue in database');
                    this.debug(`deleteVenue: venueId: ${id}`);
                    await this.venueRepository.deleteById(id);
                    this.info('deleteVenue: hard deleted venue in database');
                } else {
                    this.info('deleteVenue: soft deleting venue in database');
                    this.debug(`deleteVenue: venueId: ${id}, venue payload: {"isActive": false}`);
                    await this.venueRepository.updateById(id, { isActive: false });
                    this.info('deleteVenue: soft deleted venue in database');
                }
                if (venueDetails?.parentVenueId) {
                    const currentParentVenueId = venueDetails.parentVenueId;
                    this.info('deleteVenue: updating parent venue leaf node parentVenueId:', currentParentVenueId);
                    await this.venueRepository.execute(`
                        update "Venue"
                            set leaf_node = not exists(select venue_id from "Venue" where parent_venue_id = ${currentParentVenueId} and is_active = true)
                        where venue_id = ${currentParentVenueId} and is_active = true`)

                    this.info('deleteVenue: updated parent venue leaf node parentVenueId:', currentParentVenueId);

                }
                this.info('deleteVenue: fetchging vwh data');
                let vwhData = await this.venueRepository.execute(`select capabilities->'vwh' as vwh from "Organization" where org_id = (select top_msp_id from "Organization" where org_id = ${venueDetails?.orgId} and is_active = true) and is_active = true`)
                if (vwhData.length) {
                    vwhData = { vwhOrgId: vwhData[0].vwh.vwhOrgId, vwhVenueId: vwhData[0].vwh.vwhVenueId }
                } else {
                    vwhData = {};
                }
                this.debug('deleteVenue: vwh data: ', vwhData);
                this.info('deleteVenue: fecthed vwh data');
                this.info('deleteVenue: sending delete venue message to kafka');
                const kafkaPartitionKey = venueDetails.siteId + '';
                await this.producer.send(
                    KAFKA.TOPIC.VENUE_TOPIC,
                    identityId,
                    [{
                        key: kafkaPartitionKey,
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: hardDelete ? KAFKA.CATEGORY.HARD_DELETE_VENUE : KAFKA.CATEGORY.DELETE_VENUE,
                                data: {
                                    venueId: id,
                                    orgId: venueDetails?.orgId,
                                    parentVenueId: venueDetails?.parentVenueId,
                                    parentPath: parentPath,
                                    ...vwhData,
                                    duplicateOptions: duplicateOptions
                                }
                            }
                        })
                    }]
                );
                this.producer.send(KAFKA.TOPIC.SESSION,
                    identityId,
                    [{
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DEL_ON_VENUE_SESSION,
                                data: {
                                    venueId: id,
                                    orgId: venueDetails.orgId,
                                }
                            }
                        })
                    }])
                this.info('deleteVenue: successfully deleted venue venueId:', id);
                resolve();
            } catch (e) {
                this.error(`deleteVenue: Error: `, e);
                reject(e)
            }
        })
    }

}

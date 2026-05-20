/***
 *
 * Controller class for organization
 * @file organization.controller.ts
 * @description create, update, fetch and delete organization.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import { repository } from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import {
    del,
    get,
    param,
    post,
    put,
    patch,
    Request,
    requestBody,
    Response,
    response,
    RestBindings,
    tags,
} from "@loopback/rest";


import {
    Organization,
    Identity,
    orgIdPathProperty,
    organizationRequestProperty,
    organizationResponseProperty,
    venueRequestProperty,
    defaultCapabilities,
} from "../../models";
import {
    OrganizationRepository,
    ReaderOrganizationRepository,
    UserRepository,
    VenueRepository
} from "../../repositories";
import {

    OrgUtility,
} from "../../services";

import { BaseLogger } from "../../logging";
import { AWSBindings, KafkaBindings, S3ClientHandler, KafkaProducerHandler, Auth0Bindings, ManagementClientHandler, APIClientBindings, APIClientReq, EntityBindings, EntityHandler, EntityResponsePayload, UtilBindings, GoogleAPIHandler, VenueBindings, VenueHandler, RoleCache, CacheBindings, RedisBindings, RedisClientHandler } from "../../components";
@tags('APIs')
export class OrganizationController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(ReaderOrganizationRepository)
        public readerOrganizationRepository: ReaderOrganizationRepository,
        @repository(UserRepository)
        public userRepository: UserRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @inject(AWSBindings.S3_HANDLER)
        protected s3fileManager: S3ClientHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(Auth0Bindings.MGMT_HANDLER)
        private mgmtClientHandler: ManagementClientHandler,
        @inject(APIClientBindings.CLIENT_REQ) public apiClientReq: APIClientReq,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(UtilBindings.GOOGLE_API_HANDLER) private googleAPI: GoogleAPIHandler,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(RedisBindings.CLIENT_HANDLER) private redisClientHandler: RedisClientHandler,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(RestBindings.Http.REQUEST) protected request: Request,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.MANAGE] },
    })
    @post("/organization")
    @response(201, {
        description: "Organization model instance",
        content: {
            "application/json": {
                schema: {
                    type: "object",
                    properties: {
                        ...Util._objectWithoutProperties(organizationResponseProperty, [
                            "isActive",
                            "orgName",
                            "auth0OrgId",
                            "tipEntityId",
                        ]), venues: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: Util._objectWithProperties(venueRequestProperty, ['venueName', 'venueType', 'venueAddress','vstack'])
                            }
                        }
                    },
                },
            },
        },
    })

    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "OrganizationRequest",
                        type: "object",
                        required: ["orgDisplayName", "orgTypeId", "orgAddress"],
                        properties: {
                            ...Util._objectWithProperties(organizationRequestProperty, [
                                "orgDisplayName",
                                "orgTypeId",
                                "orgAddress",
                                "billingAddress",
                                "phone",
                                "notes",
                                "billingRecipients",
                                "identity",
                                "state",
                                "reason",
                            ]), venues: {
                                type: 'array',
                                items: {
                                    type: 'object',
                                    properties: Util._objectWithProperties(venueRequestProperty, ['venueName', 'venueType', 'venueAddress', 'venueNotes','vstack', 'passpoint'])
                                }
                            }
                        },
                    },
                },
            },
        })
        organization: any,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,
        @inject(CacheBindings.ROLE_CACHE) roleCache: RoleCache,
    ): Promise<Organization | any> {
        const identId = this.currentUser.identityId!;
        try {
            let result: any;
            let allowVenueResponse: boolean = organization?.venues?.length > 0;
            const identityPayload = organization?.identity;
            const venues = (organization.venues && organization.venues.length > 0) ? organization.venues : [{ "venueName": organization?.orgDisplayName, "venueType": 1 }];

            this.debug(`Request Body: ${JSON.stringify(organization)}`);
           
            if (venues.length > 10) {
                this.debug('A maximum of 10 venues can be created');
                Util.throwCustomError(
                    400,
                    ErrorMessage.VENUE_CREATION_LIMIT_EXCEEDED,
                    ErrorCode.VENUE_CREATION_LIMIT_EXCEEDED,
                )
            } else {
                const organizationWithoutVenues: any = Util._objectWithoutProperties(organization, ["venues", "identity"]);
                result = await this.createOrg(organizationWithoutVenues, null, venues, { kafkaOrg: true, kafkaVenue: true }, identId, identityPayload, venueHandler, roleCache);
            }

            const org = result.org;
            if (org.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID && org.level == 2) {
                try {
                    const result2: any = await this.createOrg({ "orgDisplayName": "Virtual Warehouse", "thirdPartyEnable": true, "orgTypeId": CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID, "orgAddress": org.orgAddress, capabilities: defaultCapabilities },
                        { "org_id": org.orgId, "top_msp_id": org.orgId, "level": org.level, "org_type_id": org.orgTypeId, "mfa": org.mfa, "parent_org_id": org.parentOrgId, parent_path: org.parentPath, msp_id: org.mspId, capabilities: defaultCapabilities }, [{ "venueName": "Virtual Warehouse", "venueType": 1 }], { kafkaOrg: true, kafkaVenue: true }, identId, null, venueHandler, roleCache)
                    this.debug(`Created virtual warehouse org ${result2?.org?.orgId}`)
                    await this.organizationRepository.execute(`update "Organization"
                            set capabilities = jsonb_set(capabilities,'{vwh}','{"ok":true,"vwhOrgId": ${result2?.org?.orgId}, "vwhVenueId": ${result2?.venues?.[0]?.venueId}}')
                            where org_id = ${org.orgId}`)
                    this.debug(`Update virtual warehouse org info for MSP org`)

                } catch (e) {
                    await this.hardDeleteOrgs(org.orgId)
                    throw e;
                }

            }
            this.response.status(201);
            const orgData = Util._objectWithoutProperties(org, [
                "isActive",
                "orgName",
                "auth0OrgId",
                "tipEntityId",
            ]);

            if (allowVenueResponse) {
                orgData.venues = result.venues
            }
            if (identityPayload) {
                orgData.identity = result.identity
            }
            return orgData;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    createOrg = async (organization: any, parentOrg: any, venues: any[], triggerInfo: { kafkaOrg: boolean, kafkaVenue: boolean }, identityId: string = 'unknown', identity: any, venueHandler: VenueHandler, roleCache: RoleCache) => {
        try {
            let result: {
                org: any
                venues: any[];
                identity: any
                kafkaOrgPayload: any;
                kafkaVenuePayload: any[];
            } = {
                org: {},
                venues: [],
                identity: {},
                kafkaOrgPayload: {},
                kafkaVenuePayload: []
            };
            this.info(`Request Body: ${JSON.stringify(organization)}`);

            if (!organization) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            let _parentOrg = parentOrg;
            //let parentId = this.currentUser.sessionId
            if (!_parentOrg) {
                if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                    this.debug(`Organization creation is invalid for virtual-warehouse`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION_CREATE,
                        ErrorCode.INVALID_ORGANIZATION_CREATE,
                    )
                }
                const porg = await this.organizationRepository.execute(`select org_id, level, org_type_id, mfa, parent_org_id, top_msp_id, parent_path, msp_id, capabilities from "Organization" where org_id = ${this.currentUser.sessionId} and is_active = true`)
                if (!porg.length) {
                    Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
                }
                _parentOrg = porg[0];
            }

            let res: { validated: boolean, mspId: number | null } = await this.orgutil.crossVerifyLevelForOrg(organization.orgTypeId, _parentOrg.org_type_id, _parentOrg.level, _parentOrg.parent_org_id, _parentOrg.msp_id);
            const isSubMSP = organization.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID && organization.orgTypeId == _parentOrg.org_type_id;

            if (!res.validated) {
                this.debug(`Organization creation is invalid`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION_CREATE,
                    ErrorCode.INVALID_ORGANIZATION_CREATE,
                )
            }

            if (_parentOrg.level >= CONSTANT.MAX_HIERARCHY_LEVEL) {
                this.debug(`Reached maximum organization level ${_parentOrg.level}`);
                Util.throwCustomError(400, ErrorMessage.MAXIMUM_ORGANIZATION_LEVEL, ErrorCode.MAXIMUM_ORGANIZATION_LEVEL)
            }
            if (organization.orgDisplayName) {
                const orgDisplayName = Util.validatOrgName(organization.orgDisplayName);
                if (!orgDisplayName) {
                    this.debug(`Org Name should have only alpha-numeric characters`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.ORGANIZATION_NAME_VALID,
                        ErrorCode.ORGANIZATION_NAME_VALID,
                    )
                }
            }
            if (organization.billingRecipients) {
                let e = organization.billingRecipients?.split(',')
                if (e.length) {
                    e.map((it: any) => {
                        if (!Util.emailVerify.value.test(it.trim())) {
                            this.error(`Billing Recipients email ${it.trim()} is invalid`);
                            Util.throwCustomError(422, ErrorMessage.INVALID_EMAIL, ErrorCode.INVALID_EMAIL)
                        }
                    })
                    organization.billingRecipients = Array.from(new Set(e.map((it: any) => it.toLowerCase()?.trim()))).join(',');

                }
            }
            if (organization.phone) {
                const isValidPhoneNumber = Util.isValidPhone(organization.phone)
                if (!isValidPhoneNumber) {
                    this.error(`Phone number ${organization.phone} is invalid`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_PHONENUMBER,
                        ErrorCode.INVALID_PHONENUMBER,
                    )
                }
            }

            organization.orgDisplayName = organization.orgDisplayName.replace(/\s\s+/g, " ");
            organization.orgName = Util.shrinkString(organization.orgDisplayName);
            const orgNameAlreadyExists = (
                await this.organizationRepository.execute(
                    `SELECT 1 FROM "Organization"
                   WHERE parent_org_id = $1
                     AND display_name = $2
                     AND is_active = true
                   LIMIT 1`,
                    [_parentOrg.org_id, organization.orgDisplayName]
                )
            )[0];
            if (orgNameAlreadyExists) {
                this.debug(`Org Name already exists under the same parent org`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.ORG_NAME_ALREADY_EXISTS,
                    ErrorCode.ORG_NAME_ALREADY_EXISTS
                );
            }
            const addressCache = new Map<string, { latitude: number; longitude: number; country: string, timeZone: string }>();
            let countryShortName = ''
            if (organization.orgAddress) {
                organization.orgAddress = Util.convertMultipleSpace(organization.orgAddress);

                const addressParams = ['latitude', 'longitude', 'country']
                if (venues?.length) {
                    addressParams.push('timeZone')
                }
                const addressResult = await this.googleAPI.describeAddress(organization.orgAddress?.addressLine, addressParams as any)

                if (!addressResult) {
                    this.debug(`createOrg: Google API returned null/undefined result for addressLine: ${organization.orgAddress?.addressLine}`);
                    Util.throwCustomError(400, ErrorMessage.INVALID_ADDRESS, ErrorCode.INVALID_ADDRESS)
                } else if (!addressResult?.country) {
                    this.debug(`createOrg: Google API failed to retrieve country information for addressLine: ${organization.orgAddress?.addressLine}`);
                    Util.throwCustomError(400, ErrorMessage.INVALID_ADDRESS, ErrorCode.INVALID_ADDRESS)
                } else if (addressParams.includes('timeZone') && !addressResult?.timeZone) {
                    this.debug(`createOrg: Google API failed to retrieve timeZone information for addressLine: ${organization.orgAddress?.addressLine}`);
                    Util.throwCustomError(400, ErrorMessage.INVALID_ADDRESS, ErrorCode.INVALID_ADDRESS)
                } else {
                    countryShortName = addressResult.country;
                    organization.orgAddress = { ...organization.orgAddress, latitude: addressResult.latitude, longitude: addressResult.longitude }

                    addressCache.set(organization.orgAddress.addressLine, {
                        latitude: addressResult.latitude!,
                        longitude: addressResult.longitude!,
                        country: addressResult.country!,
                        timeZone: addressResult?.timeZone ?? ''
                    });
                }
            }

            if (!(organization.billingAddress as any)?.addressLine) {
                organization.billingAddress = Util.convertMultipleSpace(organization.orgAddress);
            }
            else {
                organization.billingAddress = Util.convertMultipleSpace(organization.billingAddress);
            }

            var resFromTip: EntityResponsePayload = await this.entityHandler.createEntity({
                name: organization.orgDisplayName,
                parent: "0000-0000-0000",
            });

            if (resFromTip.error) {
                this.error(`CreateEntity: ${Util.stringifyError(resFromTip.error)}`);
                Util.throwTipError(resFromTip.error);
            }
            organization.parentOrgId = _parentOrg.org_id;
            organization.tipEntityId = resFromTip?.data?.id;
            if (_parentOrg.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID){
                organization.mfa = _parentOrg.mfa;
                organization.capabilities = {...defaultCapabilities,mfa: _parentOrg?.capabilities?.mfa};
            }

            if (organization.state) {
                if (organization.state == CONSTANT.STATE.ORG.DISABLED && !organization?.reason) {
                    this.debug('Reason is required for disabled state.');
                    Util.throwCustomError(
                        400,
                        ErrorMessage.DISABLED_REASON_NOT_FOUND,
                        ErrorCode.DISABLED_REASON_NOT_FOUND,
                    )
                }
            }
            else {
                organization.state = CONSTANT.STATE.ORG.OPPORTUNITY
                delete organization.reason;
            }
            if (organization.state != CONSTANT.STATE.ORG.DISABLED && organization?.reason)
                delete organization.reason;

            // if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
            //     organization.state = CONSTANT.STATE.MSP.OPPORTUNITY
            // }
            // else if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            //     organization.state = CONSTANT.STATE.BUSINESS.OPPORTUNITY
            // } else if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
            //     organization.state = CONSTANT.STATE.BUSINESS.OPPORTUNITY
            // }

            try {

                organization.level = _parentOrg.level + 1;
                if (_parentOrg.level > 1) {
                    organization.topMspId = _parentOrg.top_msp_id;
                }
                if (res.mspId) {
                    organization.mspId = res.mspId;
                }
                organization.marketplaceEnable = !isSubMSP;
                if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                    organization.marketplaceEnable = false;
                    organization.mfa = false;
                    organization.lidarScan = false;
                    organization.thirdPartyEnable = true;
                }
                //lidarScan
                const neworg: any = await this.organizationRepository.create(organization);
                const parentPath = [..._parentOrg.parent_path, _parentOrg.org_id]
                let currOrgUpdateQuery = `parent_path = '{${parentPath.join(',')}}'`
                if (organization.level == 2) {
                    neworg.topMspId = neworg.orgId;
                    currOrgUpdateQuery += `, top_msp_id = ${neworg.orgId}`
                }
                if (organization.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                    neworg.mspId = neworg.orgId;
                    currOrgUpdateQuery += `, msp_id = ${neworg.orgId}`
                }
                await this.organizationRepository.execute(`update "Organization"
                        set ${currOrgUpdateQuery} where org_id = ${neworg.orgId}`)

                let leafNodeUpdateParentQuery = '';
                if (neworg.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                    leafNodeUpdateParentQuery = `update "Organization" set leaf_node = false where org_id = ${organization?.parentOrgId} and leaf_node = true`
                }
                const [_] = await Promise.all([leafNodeUpdateParentQuery ? this.organizationRepository.execute(leafNodeUpdateParentQuery) : Promise.resolve(null)])
                result.kafkaOrgPayload = {
                    orgId: neworg.orgId,
                    tipEntityId: neworg.tipEntityId,
                    orgDisplayName: neworg.orgDisplayName,
                    orgAddress: neworg.orgAddress,
                    billingAddress: neworg.billingAddress,
                    ...(neworg.phone !== undefined ? { phone: neworg.phone } : {}),
                    ...(neworg.notes !== undefined ? { notes: neworg.notes } : {}),
                    billingRecipients: neworg.billingRecipients,
                    orgName: organization.orgName,
                    orgTypeId: neworg.orgTypeId,
                    leafNode: neworg.leafNode,
                    state: neworg.state,
                    parentOrgId: organization.parentOrgId,
                    marketplaceEnable: neworg.marketplaceEnable,
                    country: countryShortName,
                    thirdPartyEnable: neworg.thirdPartyEnable,
                    mspId: res.mspId || neworg.orgId,
                    topMspId: neworg.topMspId,
                    parentPath: parentPath,
                    level: neworg.level,
                }
                const kafkaPartitionKey = result.kafkaOrgPayload.mspId + '';

                if (triggerInfo?.kafkaOrg) {
                    await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                        identityId,
                        [{
                            key: kafkaPartitionKey,
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.CREATE_ORG,
                                    data: result.kafkaOrgPayload
                                }
                            })
                        }])
                }
                let identityApiResponse: any
                if (identity) {
                    const identityPayload = { ...identity, orgId: neworg.orgId, };
                    delete identityPayload.venues;
                    identityPayload.allVenues = true;
                    if (identityPayload?.roleIds?.length && !(await roleCache.isAdminRole(identityPayload.roleIds[0]))) {
                        this.debug(`Invalid role assigned to the user: ${identityPayload.roleIds}`);
                        Util.throwCustomError(
                            422,
                            ErrorMessage.INVALID_ROLE,
                            ErrorCode.INVALID_ROLE,
                        )
                    }

                    identityApiResponse = await this.apiClientReq.interMicroServiceCallUsingReq({ method: 'POST', url: `http://localhost:${process.env.PORT}/api/v1/identity`, data: identityPayload });

                    if (identityApiResponse.error) {
                        this.error(`Failed to create identity: ${identityApiResponse.error.message}`);

                        await this.organizationRepository.deleteById(neworg.orgId)

                        await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                            identityId,
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: identityId,
                                    message: {
                                        category: KAFKA.CATEGORY.HARD_DELETE_ORG,
                                        data: { orgId: neworg?.orgId, orgTypeId: neworg.orgTypeId, parentPath: parentPath, topMspId: neworg.topMspId },
                                    },
                                })
                            }]
                        );
                        this.producer.send(KAFKA.TOPIC.SESSION,
                            identityId,
                            [{
                                value: JSON.stringify({
                                    id: identityId,
                                    message: {
                                        category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                        data: { orgId: neworg?.orgId },
                                    },
                                })
                            }]
                        );
                        if (neworg.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                            await this.organizationRepository.execute(`
                                    with child as(
                                        select count(*)::integer as "child" from "Organization" where parent_org_id = ${organization.parentOrgId} and is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                                        )
                                        
                                        update "Organization"
                                        set leaf_node = true
                                        where org_id = ${organization.parentOrgId} and exists(select 1 from child where child = 0)
                                        `)
                        }
                        throw identityApiResponse.error;

                    } else {
                        this.debug(`createIdentity: Successfully created identity`);
                        result.identity = identityApiResponse.data;
                    }
                }
                if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(neworg?.orgTypeId)) {


                    if (venues) {
                        if (venues.length == 1 && !venues[0].venueAddress) {
                            venues[0].venueName = neworg.orgDisplayName;
                            venues[0].venueAddress = neworg?.orgAddress;
                        }

                        const { results, errors } = await PromisePool.withConcurrency(Math.min(4, venues.length))
                            .for(venues)
                            .process(async (_venue) => {
                                try {
                                    _venue.orgId = neworg?.orgId;
                                    const newvenue = await venueHandler.createVenue(_venue, { org: { tipEntityId: neworg.tipEntityId, orgId: neworg.orgId, orgTypeId: neworg.orgTypeId }, addressCache, schedulePermission: false });
                                    return {
                                        status: "success",
                                        venueId: newvenue.venueId,
                                        orgId: newvenue.orgId,
                                        venueName: newvenue.venueName,
                                        venueAddress: newvenue.venueAddress,
                                        venueType: newvenue.venueType,
                                        state: newvenue.state,
                                        venueNotes: newvenue.venueNotes,
                                    };
                                } catch (error) {
                                    this.error(`Error processing venue: `, error);
                                    return {
                                        status: "failed",
                                        venueName: _venue.venueName,
                                        venueAddress: _venue.venueAddress,
                                        error: Util.getInternalError(error)
                                    };
                                }
                            });

                        if (results.length == 1 && results[0].status == "failed") {
                            if (identityApiResponse?.data) {
                                this.debug('Deleting identity from database')
                                const delResponse = await this.apiClientReq.interMicroServiceCallUsingReq({ method: 'DELETE', url: `http://localhost:${process.env.PORT}/api/v1/identity/${identityApiResponse.data.identityId}` })
                                if (delResponse.error) {
                                    this.warn(`Unable to remove identity ${identityApiResponse.data.identityId}, error: ${delResponse.error}`)
                                }
                            }

                            this.debug('Deleting organization from database due to failed venue creation')
                            await this.organizationRepository.deleteById(neworg.orgId)

                            this.debug(`Publishing Kafka org-delete message`)
                            await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                                identityId,
                                [{
                                    key: kafkaPartitionKey,
                                    value: JSON.stringify({
                                        id: identityId,
                                        message: {
                                            category: KAFKA.CATEGORY.HARD_DELETE_ORG,
                                            data: { orgId: neworg?.orgId, orgTypeId: neworg.orgTypeId, parentPath: parentPath, topMspId: neworg.topMspId },
                                        },
                                    })
                                }]
                            );
                            this.producer.send(KAFKA.TOPIC.SESSION,
                                identityId,
                                [{
                                    value: JSON.stringify({
                                        id: identityId,
                                        message: {
                                            category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                            data: { orgId: neworg?.orgId },
                                        },
                                    })
                                }]
                            );
                            if (neworg.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                                await this.organizationRepository.execute(`
                                        with child as(
                                            select count(*)::integer as "child" from "Organization" where parent_org_id = ${organization.parentOrgId} and is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                                            )
                                            
                                            update "Organization"
                                            set leaf_node = true
                                            where org_id = ${organization.parentOrgId} and exists(select 1 from child where child = 0)
                                            `)
                            }

                            throw results[0].error
                        }
                        result.venues = results;
                    }
                }

                result.org = { ...neworg, parentPath };
                return result;
            } catch (e) {
                this.entityHandler.deleteEntity({ id: organization.tipEntityId });
                throw e;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("/organization")
    @response(200, {
        description: "Organization",
        content: {
            "application/json": {
                schema: {
                    title: "OrganizationResponse",
                    description: "Organization response",
                    type: "object",
                    properties: Util._objectWithoutProperties(organizationResponseProperty, [
                        "auth0OrgId",
                        "isActive",
                        "orgName",
                        "tipEntityId",
                    ]),
                },
            },
        },
    })
    async find():
        Promise<Organization | any | undefined> {
        let orgId: number = this.currentUser.permissionId;
        try {
            if (!orgId) {
                this.error(`Organization not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            const data = await this.readerOrganizationRepository.findById(orgId, {
                fields: {
                    auth0OrgId: false,
                    isActive: false,
                    orgName: false,
                    tipEntityId: false,
                },
            });

            return data;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("/organization/{id}")
    @response(200, {
        description: "Organization model instance",
        content: {
            "application/json": {
                schema: {
                    title: "OrganizationResponse",
                    description: "Organization response",
                    type: "object",
                    properties: Util._objectWithoutProperties(organizationResponseProperty, [
                        "auth0OrgId",
                        "isActive",
                        "orgName",
                        "tipEntityId",
                    ]),
                },
            },
        },
    })
    async findById(
        @param(orgIdPathProperty) id: number
    ): Promise<Organization | undefined | null> {
        try {
            await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId, id);
            const org = await this.readerOrganizationRepository.findOne({
                where: { orgId: id, isActive: true },
                fields: {
                    auth0OrgId: false,
                    isActive: false,
                    orgName: false,
                    tipEntityId: false,
                },
            });
            if (!org) {
                this.error(`No organization found with org id ${id} and isActive as true`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            return org;
        } catch (e) {
            this.error(`Error `, e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.UPDATE] },
    })
    @put("/organization/{id}")
    @response(200, {
        description: "Organization model instance",
        content: {
            "application/json": {
                schema: {
                    type: "object",
                    properties: Util._objectWithoutProperties(organizationResponseProperty, [
                        "isActive",
                        "orgName",
                        "auth0OrgId",
                        "tipEntityId",
                    ]),
                },
            },
        },
    })
    async updateById(
        @param(orgIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "OrganizationUpdate",
                        description: "Update organization details",
                        type: "object",
                        additionalProperties: false,
                        properties: {
                            ...Util._objectWithProperties(organizationRequestProperty, [
                                "orgDisplayName",
                                "orgAddress",
                                "billingAddress",
                                "phone",
                                "notes",
                                "billingRecipients",
                                "billingContact",
                                "state",
                                "reason",
                                "capabilities",
                                //
                                "marketplaceEnable",
                                "OLSEnable",
                                "vxLAN",
                                "thirdPartyEnable",
                                "lidarScan",
                                "mfa",

                            ])
                        },
                    },
                },
            },
        })
        organization: any
    ): Promise<Organization | null | undefined> {
        const identId = this.currentUser.identityId;
        try {
            this.debug(`Request Body: ${JSON.stringify(organization)}`);

            if (!organization || Object.keys(organization).length == 0) {
                this.debug(`Request body not sent`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            if (organization.orgDisplayName != undefined) {
                if (!Util.validatOrgName(organization.orgDisplayName)) {
                    this.debug(`Name: ${organization.orgDisplayName} should have only alpha-numeric characters`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.ORGANIZATION_NAME_VALID,
                        ErrorCode.ORGANIZATION_NAME_VALID,
                    )
                }
            }
            if (organization.billingRecipients) {
                const recipientsEmails = organization.billingRecipients?.split(',')
                if (recipientsEmails.length) {
                    recipientsEmails.map((it: any) => {
                        if (!Util.emailVerify.value.test(it.trim())) {
                            this.debug(`Billing Recipients email ${it.trim()} is invalid`);
                            Util.throwCustomError(422, ErrorMessage.INVALID_EMAIL, ErrorCode.INVALID_EMAIL)
                        }
                    })
                    organization.billingRecipients = Array.from(new Set(recipientsEmails.map((it: any) => it.toLowerCase().trim()))).join(',');
                }
            }

            if (organization.phone) {
                if (!Util.isValidPhone(organization.phone)) {
                    this.debug(`Phone number ${organization.phone} is invalid`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_PHONENUMBER,
                        ErrorCode.INVALID_PHONENUMBER,
                    )
                }
            }

            let orgDetails: any = await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId, id, ['auth0_org_id', 'tip_entity_id', 'display_name', 'state', 'org_type_id', 'address', 'mfa', 'top_msp_id', 'parent_org_id', 'capabilities', 'msp_id']);
            this.info(`Organization details for org id ${id}: ${JSON.stringify(orgDetails)}`);

            if (!orgDetails) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                this.debug(`Cannot update virtual warehouse organization by a user ${id}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }
            if ([CONSTANT.LEVEL_TYPE.SHASTA.ID, CONSTANT.LEVEL_TYPE.BUSINESS.ID].includes(orgDetails.org_type_id)) {
                delete organization.mfa
            }
            // Single transaction to cover capability propagation + MFA updates + final org update
            let mainTx = await this.organizationRepository.dataSource.beginTransaction({
                isolationLevel: "READ COMMITTED",
                timeout: 30000
            });


            const extracCheckFields = ["marketplaceEnable", "OLSEnable", "vxLAN", "thirdPartyEnable", "lidarScan", "capabilities"]
            if (!this.currentUser.isShastaAdmin) {
                organization = Util._objectWithoutProperties(organization, extracCheckFields);
            }

            if (!Object.keys(organization).length) {
                return await this.organizationRepository.findById(id, {
                    fields: {
                        auth0OrgId: false,
                        isActive: false,
                        orgName: false,
                        tipEntityId: false,
                    },
                });
            }


            if (organization?.state && orgDetails.state != organization.state) {
                if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                    if (this.currentUser.isBusinessAdmin) {
                        this.debug(`Invalid access(Logged in as business admin)`)
                        Util.throwCustomError(
                            403,
                            ErrorMessage.INVALID_ACCESS,
                            ErrorCode.INVALID_ACCESS,
                        )
                    }
                }
                if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID) {

                    if (!this.currentUser.isShastaAdmin) {
                        this.debug(`Invalid access not a Shasta Admin`)
                        Util.throwCustomError(
                            403,
                            ErrorMessage.INVALID_ACCESS,
                            ErrorCode.INVALID_ACCESS,
                        )
                    }
                }
                if (organization.state == CONSTANT.STATE.ORG.DISABLED && !organization?.reason) {
                    this.debug('Reason is required for disabled state.');
                    Util.throwCustomError(
                        400,
                        ErrorMessage.DISABLED_REASON_NOT_FOUND,
                        ErrorCode.DISABLED_REASON_NOT_FOUND,
                    )
                }
            }

            if (organization.state != CONSTANT.STATE.ORG.DISABLED)
                organization.reason = null;

            let isEntityNameUpdated = false;
            if (organization.orgDisplayName) {
                organization.orgDisplayName = organization.orgDisplayName.replace(/\s\s+/g, " ");
                if (organization.orgDisplayName != orgDetails.display_name) {
                    const orgNameAlreadyExists = (
                        await this.organizationRepository.execute(
                            `SELECT 1 FROM "Organization"
                           WHERE 
                             ${orgDetails.parent_org_id ? `parent_org_id = ${orgDetails.parent_org_id}` : 'parent_org_id is null'}
                             AND display_name = $1
                             AND is_active = true
                           LIMIT 1`,
                            [organization.orgDisplayName]
                        )
                    )[0];

                    if (orgNameAlreadyExists) {
                        this.debug(`Org Name already exists under the same parent org`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.ORG_NAME_ALREADY_EXISTS,
                            ErrorCode.ORG_NAME_ALREADY_EXISTS
                        );
                    }

                    var resFromTip: MAPI = await this.entityHandler.updateEntity({ id: orgDetails.tip_entity_id, name: organization.orgDisplayName })

                    if (resFromTip.error) {
                        this.error(`Error tip UpdateEntity: `, resFromTip.error);
                        Util.throwTipError(resFromTip);
                    }
                    isEntityNameUpdated = true;
                }

            }

            let otherPayload: any = { orgId: id }

            if (organization.orgAddress) {
                organization.orgAddress = Util.convertMultipleSpace(organization.orgAddress);

                if (organization.orgAddress.addressLine != orgDetails?.address?.addressLine) {
                    const addressResult = await this.googleAPI.describeAddress(organization.orgAddress?.addressLine, ['latitude', 'longitude', 'country'])

                    if (!addressResult || !addressResult?.country) {
                        this.debug(`updateOrg: Failed to get country short name with addressLine: ${organization.orgAddress?.addressLine}`);
                        Util.throwCustomError(400, ErrorMessage.INVALID_ADDRESS, ErrorCode.INVALID_ADDRESS)
                    } else {
                        otherPayload.country = addressResult.country;
                        organization.orgAddress = { ...organization.orgAddress, latitude: addressResult.latitude, longitude: addressResult.longitude }
                    }
                }
            }
            try {
                // await this.organizationRepository.updateById(id, organization);
                if (organization.orgDisplayName) {
                    otherPayload.orgDisplayName = organization.orgDisplayName
                }
                if (organization.orgAddress) {
                    otherPayload.orgAddress = organization.orgAddress

                }
                if (!(organization.billingAddress as any)?.addressLine && organization.orgAddress) {
                    organization.billingAddress = Util.convertMultipleSpace(organization.orgAddress);
                    otherPayload.billingAddress = organization.billingAddress
                }

                else if (organization.billingAddress) {
                    organization.billingAddress = Util.convertMultipleSpace(organization.billingAddress);
                    otherPayload.billingAddress = organization.billingAddress

                }

                if (organization.notes != undefined) {
                    otherPayload.notes = organization.notes
                }
                if (organization.state != undefined) {
                    otherPayload.state = organization.state
                }

                if (organization.phone != undefined) {
                    otherPayload.phone = organization.phone
                }
                if (organization.billingRecipients != undefined) {
                    otherPayload.billingRecipients = organization.billingRecipients
                }

                if (organization.billingContact != undefined) {
                    otherPayload.billingContact = organization.billingContact
                }

                let capabilitiesToUpdate: CAPABILITIES = {};
                if (organization.capabilities) {
                    const newCapabilities = organization.capabilities;
                    const existingCapabilities = orgDetails.capabilities;

                    if (newCapabilities?.ssh) {
                    const requestedSSH = newCapabilities.ssh;
                    const existingSSH = existingCapabilities?.ssh || {};

                    const apChanged =
                        requestedSSH.ap !== undefined &&
                        requestedSSH.ap !== existingSSH?.ap;

                    const switchChanged =
                        requestedSSH.switch !== undefined &&
                        requestedSSH.switch !== existingSSH?.switch;

                    if (apChanged || switchChanged) {
                        if (!this.currentUser.isShastaAdmin) {
                            Util.throwCustomError(
                                403,
                                ErrorMessage.INVALID_ACCESS,
                                ErrorCode.INVALID_ACCESS
                            );
                        }   
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            ssh: {
                                ap: requestedSSH.ap ?? existingSSH?.ap ?? false,
                                switch: requestedSSH.switch ?? existingSSH?.switch ?? false
                            }
                        };
                    }
                    }
                    if (newCapabilities?.sso) {
                        //No need to update sso capability as it is not editable
                        delete organization.capabilities.sso;
                    }
                    if (newCapabilities?.vwh) {
                        //No need to update vwh capability as it is not editable
                        delete organization.capabilities.vwh;
                    }
                    if (newCapabilities?.vxlan && newCapabilities.vxlan.ok !== undefined &&
                        newCapabilities.vxlan.ok !== existingCapabilities?.vxlan?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            vxlan: { ok: newCapabilities.vxlan.ok }
                        };
                    }
                    if (newCapabilities?.lidar_scan && newCapabilities.lidar_scan.ok !== undefined &&
                        newCapabilities.lidar_scan.ok !== existingCapabilities?.lidar_scan?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            lidar_scan: { ok: newCapabilities.lidar_scan.ok }
                        };
                    }
                    if (newCapabilities?.third_party_model && newCapabilities.third_party_model.ok !== undefined &&
                        newCapabilities.third_party_model.ok !== existingCapabilities?.third_party_model?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            third_party_model: { ok: newCapabilities.third_party_model.ok }
                        };
                    }
                    if (newCapabilities?.ols && newCapabilities.ols.ok !== undefined &&
                        newCapabilities.ols.ok !== existingCapabilities?.ols?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            ols: { ok: newCapabilities.ols.ok }
                        };
                    }
                    if (newCapabilities?.marketplace && newCapabilities.marketplace.ok !== undefined &&
                        newCapabilities.marketplace.ok !== existingCapabilities?.marketplace?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            marketplace: { ok: newCapabilities.marketplace.ok }
                        };
                    }
                    if (
                        orgDetails.org_type_id === CONSTANT.LEVEL_TYPE.MSP.ID &&
                        newCapabilities?.ucentral_tools &&
                        newCapabilities.ucentral_tools.ok !== undefined &&
                        newCapabilities.ucentral_tools.ok !== existingCapabilities?.ucentral_tools?.ok
                      ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            ucentral_tools: { ok: newCapabilities.ucentral_tools.ok }
                        };
                      }
                    if (newCapabilities?.notifications && newCapabilities.notifications.ok !== undefined &&
                        newCapabilities.notifications.ok !== existingCapabilities?.notifications?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            notifications: { ok: newCapabilities.notifications.ok }
                        };
                    }
                    if (orgDetails.org_type_id === CONSTANT.LEVEL_TYPE.MSP.ID && newCapabilities?.tos && newCapabilities.tos.ok !== undefined &&
                        newCapabilities.tos.ok !== existingCapabilities?.tos?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            tos: { ok: newCapabilities.tos.ok }
                        };
                    }
                    if (orgDetails.org_type_id === CONSTANT.LEVEL_TYPE.MSP.ID && newCapabilities?.mfa && newCapabilities.mfa.ok !== undefined &&
                        newCapabilities.mfa.ok !== existingCapabilities?.mfa?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            mfa: { ok: newCapabilities.mfa.ok }
                        };
                    }
                    if (newCapabilities.passpoint && newCapabilities.passpoint.ok !== undefined &&
                        newCapabilities.passpoint.ok !== existingCapabilities?.passpoint?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            passpoint: { ok: newCapabilities.passpoint.ok }
                        };
                    }
                    if (newCapabilities.advanced_passpoint && newCapabilities.advanced_passpoint.ok !== undefined &&
                        newCapabilities.advanced_passpoint.ok !== existingCapabilities?.advanced_passpoint?.ok
                    ) {
                        capabilitiesToUpdate = {
                            ...capabilitiesToUpdate,
                            advanced_passpoint: { ok: newCapabilities.advanced_passpoint.ok }
                        };
                    }

                    if (Object.keys(capabilitiesToUpdate).length > 0) {
                        organization.capabilities = {
                            ...orgDetails.capabilities,
                            ...capabilitiesToUpdate
                        };
                        otherPayload.capabilities = {
                            ...capabilitiesToUpdate
                        };
                    } else {
                        delete organization.capabilities;
                    }

                    if (capabilitiesToUpdate?.tos) {
                        // Execute a single update query for all child organizations
                        await this.organizationRepository.execute(
                            `UPDATE "Organization" 
                                        SET capabilities = jsonb_set(capabilities, '{tos}', $1::jsonb),
                                            updated_at = NOW() 
                                        WHERE org_id in (
                                            SELECT org_id 
                                            FROM "Organization" 
                                            WHERE $2 = ANY(parent_path) 
                                            AND is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                                        )`,
                            [JSON.stringify({ ok: capabilitiesToUpdate.tos.ok }), id],
                            { transaction: mainTx }
                        );
                    }
                    if (capabilitiesToUpdate?.passpoint && orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID) {

                        // Execute a single update query for all child organizations
                        await this.organizationRepository.execute(
                            `UPDATE "Organization" 
                                        SET capabilities = jsonb_set(capabilities, '{passpoint}', $1::jsonb),
                                            updated_at = NOW() 
                                        WHERE org_id in (
                                            SELECT org_id 
                                            FROM "Organization" 
                                            WHERE $2 = ANY(parent_path) 
                                            AND is_active = true
                                        )`,
                            [JSON.stringify({ ok: capabilitiesToUpdate.passpoint.ok }), id],
                            { transaction: mainTx }
                        );
                    }
                    if (capabilitiesToUpdate?.advanced_passpoint && orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID) {
                        // Execute a single update query for all child organizations
                        await this.organizationRepository.execute(
                            `UPDATE "Organization" 
                                        SET capabilities = jsonb_set(capabilities, '{advanced_passpoint}', $1::jsonb),
                                            updated_at = NOW() 
                                        WHERE org_id in (
                                            SELECT org_id 
                                            FROM "Organization" 
                                            WHERE $2 = ANY(parent_path) 
                                            AND is_active = true
                                        )`,
                            [JSON.stringify({ ok: capabilitiesToUpdate.advanced_passpoint.ok }), id],
                            { transaction: mainTx }
                        );
                    }
                    if (capabilitiesToUpdate?.ucentral_tools) {
                        await this.organizationRepository.execute(
                            `UPDATE "Organization"
                             SET capabilities = jsonb_set(capabilities, '{ucentral_tools}', $1::jsonb),
                                 updated_at = NOW()
                             WHERE org_id in (
                                 SELECT org_id
                                 FROM "Organization"
                                 WHERE $2 = ANY(parent_path)
                                 AND is_active = true
                                 and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                             )`,
                            [JSON.stringify({ ok: capabilitiesToUpdate.ucentral_tools.ok }), id],
                            { transaction: mainTx }
                        );
                    }
                    if(capabilitiesToUpdate?.mfa && orgDetails?.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID){
                         // Execute a single update query for all child organizations
                         await this.organizationRepository.execute(
                            `UPDATE "Organization" 
                                        SET capabilities = jsonb_set(capabilities, '{mfa}', $1::jsonb),
                                            updated_at = NOW() 
                                        WHERE org_id in (
                                            SELECT org_id 
                                            FROM "Organization" 
                                            WHERE $2 = ANY(parent_path) 
                                            AND is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                                        )`,
                            [JSON.stringify({ ok: capabilitiesToUpdate.mfa.ok }), id],
                            { transaction: mainTx }
                        );
                        const orglist: any = orgDetails?.org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID ? await this.organizationRepository.execute(`select array_agg(org_id) from "Organization" where ${id} = any(parent_path) and is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}`) : [{array_agg: []}];
                        const orgIdsChanges = [id, ...orglist[0]?.array_agg];
                        if (orgIdsChanges.length) {
                            await PromisePool.withConcurrency(1)
                                .for(orgIdsChanges)
                                .process(async (orgId: any) => {
                                        const failedCount = await this.orgutil.performMFACheck(orgId, capabilitiesToUpdate.mfa?.ok);
                                        if (failedCount?.length) {
                                            this.error(`[${orgId}] Failed to update MFA, ${JSON.stringify(failedCount)}`);
                                        }
                                     
                                });
                        }

                    }
                }

                if (!Object.keys(organization).length) {
                    return await this.organizationRepository.findById(id, {
                        fields: {
                            auth0OrgId: false,
                            isActive: false,
                            orgName: false,
                            tipEntityId: false,
                        },
                    });
                }
                organization.updatedAt = new Date();
                await this.organizationRepository.updateById(id, organization, { transaction: mainTx });
                this.debug(`updated organization with payload ${JSON.stringify(organization)}`);




                // Commit once all DB mutations are done (before Kafka side-effects)
                await mainTx.commit();

                const kafkaPayloadArr = [];
                const kafkaPartitionKey = orgDetails.msp_id + '';

                if (Object.keys(otherPayload).length > 1) {
                    kafkaPayloadArr.push({
                        key: kafkaPartitionKey,
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.UPDATE_ORG,
                                data: otherPayload
                            }
                        })
                    })
                }



                if (kafkaPayloadArr.length) {
                    await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                        identId,
                        kafkaPayloadArr
                    )
                }

                return await this.organizationRepository.findById(id, {
                    fields: {
                        auth0OrgId: false,
                        isActive: false,
                        orgName: false,
                        tipEntityId: false,
                    },
                });
            } catch (e) {
                // Rollback transaction if still active
                // (covers any failure after starting the unified transaction)
                await mainTx.rollback();
                this.debug(`Rolled back transaction for update org id ${id}`);

                if (isEntityNameUpdated) {
                    this.entityHandler.updateEntity({
                        id: orgDetails.tip_entity_id,
                        name: orgDetails.display_name,
                    });
                }

                throw e;
            }
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.UPDATE] },
    })
    @patch("/organization/{id}")
    @response(200, {
        description: "Partial update of the Organization instance",
        content: {
            "application/json": {
                schema: {
                    type: "object",
                    properties: Util._objectWithoutProperties(organizationResponseProperty, [
                        "isActive",
                        "orgName",
                        "auth0OrgId",
                        "tipEntityId",
                    ]),
                },
            },
        },
    })
    async partialUpdateById(
        @param(orgIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "OrganizationPatch",
                        description: "Partial update organization details",
                        type: "object",
                        additionalProperties: false,
                        properties: {
                            ...Util._objectWithProperties(organizationRequestProperty, [
                                "orgDisplayName",
                                "orgAddress",
                                "billingAddress",
                                "phone",
                                "notes",
                                "billingRecipients",
                                "billingContact",
                                "state",
                                "reason",
                                "capabilities",
                                // special case for these
                                "marketplaceEnable",
                                "OLSEnable",
                                "vxLAN",
                                "thirdPartyEnable",
                                "lidarScan",
                                "mfa"
                            ]),
                        },
                    },
                },
            },
        })
        organization: Partial<Organization>,
    ): Promise<Organization | null | undefined> {
        return this.updateById(id, organization)
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.DELETE] },
    })
    @del("/organization/{id}")
    @response(204, {
        description: "Organization DELETE success",
    })
    async deleteById(@param(orgIdPathProperty) id: number): Promise<any> {
        if (this.request.query?.delete) {
            return this.hardDeleteOrgs(id);
        }
        const identityId = this.currentUser.identityId
        try {
            const triggerInfo = { kafkaOrg: false }
            const result = await this.deleteOrg(id, null, triggerInfo, this.currentUser.identityId)
            let result_vwh: any = null;
            if (result.org.level == 2) {
                let retryCount = 1;
                const delVWHOrg = () => {
                    return new Promise(async (resolve, reject) => {
                        const vwh_org = await this.organizationRepository.execute(`select org_id, level, tip_entity_id, parent_org_id, leaf_node, mfa, org_type_id, top_msp_id, parent_path,capabilities, msp_id
                             from "Organization" where parent_org_id = ${id} and is_active = true and org_type_id = ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}`)
                        if (!vwh_org?.length) {
                            this.warn("Could not find virtual warehouse org of the given organization: " + id)
                            resolve(null);
                        } else {

                            this.deleteOrg(vwh_org[0].org_id, vwh_org[0], triggerInfo, this.currentUser.identityId)
                                .then((it: any) => {
                                    resolve(it);
                                }).catch((err: any) => {
                                    if (retryCount > 0) {
                                        return resolve(this.deleteOrg(vwh_org[0].org_id, vwh_org[0], triggerInfo, this.currentUser.identityId))
                                    }
                                    retryCount--;
                                    this.warn("Unable to delete virtual warehouse org of the given organization: " + id)
                                    reject(err);
                                })

                        }
                    })
                }
                result_vwh = await delVWHOrg();
            }
            if (!triggerInfo.kafkaOrg) {
                const kafkaPartitionKey = result.kafkaOrgPayload.mspId + '';
                await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                    identityId,
                    [{
                        key: kafkaPartitionKey,
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_ORG,
                                data: result.kafkaOrgPayload
                            }
                        })
                    }])
                this.producer.send(KAFKA.TOPIC.SESSION,
                    identityId,
                    [{
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                data: { orgId: result?.kafkaOrgPayload?.orgId },
                            },
                        })
                    }]
                );
                if (result_vwh) {
                    const kafkaPartitionKey = result_vwh.kafkaOrgPayload.mspId + '';
                    await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                        identityId,
                        [{
                            key: kafkaPartitionKey,
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.DELETE_ORG,
                                    data: result_vwh.kafkaOrgPayload
                                }
                            })
                        }])
                    this.producer.send(KAFKA.TOPIC.SESSION,
                        identityId,
                        [{
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                    data: { orgId: result_vwh?.kafkaOrgPayload?.orgId },
                                },
                            })
                        }]
                    );
                }
            }
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    async deleteOrg(id: number, _orgDetails: any, triggerInfo: { kafkaOrg: boolean }, identityId: string = 'unknown'): Promise<any> {
        try {
            if (this.currentUser.permissionId == id) {
                this.debug(`Trying to delete self organization ${this.currentUser.permissionId}`);
                Util.throwCustomError(
                    405,
                    ErrorMessage.SELF_ORGANIZATION_DELETE,
                    ErrorCode.SELF_ORGANIZATION_DELETE,
                )
            }
            let orgDetails: any = _orgDetails ? _orgDetails : await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId, id, ['org_id', 'level', 'tip_entity_id', 'parent_org_id', 'leaf_node', 'mfa', 'org_type_id', 'top_msp_id', 'parent_path','capabilities', 'msp_id']);
            if (!orgDetails) {
                this.debug(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (!_orgDetails && orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                this.debug(`Cannot delete virtual warehouse organization by a user ${id}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }


            if (!orgDetails.leaf_node) {
                this.debug(`Child organization is present within this org`)
                Util.throwCustomError(
                    405,
                    ErrorMessage.SUB_ORGANIZATION_PRESENT,
                    ErrorCode.SUB_ORGANIZATION_PRESENT,
                )
            }

            let identitiesToBeDeleted: string[] = [];

            if (orgDetails.org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const userList: any = await this.userRepository.execute(`

                      with list as( select idn.identity_id, idn.auth0_identity_id, idn.top_msp_id
                        from "Identity" idn  
                        join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                            idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${id}
                        )
                        group by iro.org_id, idn.identity_id),
                        list_with_org as (
                        select idn.identity_id,idn.auth0_identity_id, idn.top_msp_id,  min(coalesce(iro.org_id, 0)) as action,
                            (select array_agg(u) from (select unnest(array_agg(distinct iro.org_id)) as u) un where u is not null)  as orgs
                        from list idn  
                        left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                            idn.identity_id = iro.identity_id and iro.org_id != ${id}
                        )
                        group by idn.identity_id, idn.auth0_identity_id, idn.top_msp_id
        
                        )
                        select identity_id,auth0_identity_id, list_with_org.top_msp_id, action, bool_or((capabilities->'mfa'->>'ok')::boolean) as mfa from list_with_org
                            join "Organization" org
                            on (orgs is null or (org.org_id = any(list_with_org.orgs) and is_active = true))
                    group by identity_id, auth0_identity_id,action, list_with_org.top_msp_id
        
                    `)
                if (userList.length) {
                    const delUserAuth: { auth0_identity_id: string, top_msp_id: number }[] = userList.filter((it: any) => it.action == 0).map((it: any) => { return { auth0_identity_id: it.auth0_identity_id, top_msp_id: it.top_msp_id } })//.map((it: any) => it.auth0_identity_id)

                    const unassignAuth: string[] = userList.filter((it: any) => it.action != 0).map((it: any) => it.auth0_identity_id)
                    const delIdent: string[] = userList.filter((it: any) => it.action == 0).map((it: any) => it.identity_id)
                    identitiesToBeDeleted = delIdent
                    //const delRelIdent: string[] = userList.map((it: any) => it.identity_id)
                    const mfaIdentity: { auth0_identity_id: string, top_msp_id: number }[] = orgDetails?.capabilities?.mfa?.ok ? userList.filter((it: any) => it.action != 0 && !it.mfa).map((it: any) => { return { auth0_identity_id: it.auth0_identity_id, top_msp_id: it.top_msp_id } }) : [];

                    let finalDelete: any = await Promise.all([
                        this.mgmtClientHandler.deleteMultipleUsers(delUserAuth),
                        this.orgutil.deleteMultipleUsers(delIdent),
                        this.organizationRepository.execute(`
                            delete from "IdentityRolewithOrg"
                            where org_id = ${id}`),
                        this.orgutil.updateMFAOnIdentities(mfaIdentity, { use_mfa: false })
                    ]);
                    if (finalDelete[0].error) {
                        this.error(`Error Auth0 deleteUser: ${Util.stringifyError(finalDelete[0].error)}`);
                        Util.throwAuth0Error(finalDelete[0].error);
                    }

                    delIdent.map((identityId: string) => this.s3fileManager.deleteObject(`${process.env.IDENTITY_FOLDER}/image-${identityId}.png`))
                    
                    // Delete identities from Redis 
                    if (delIdent.length > 0) {
                        try {
                            this.info(`Deleting identities: ${delIdent.join(', ')} from Redis`);
                            await this.redisClientHandler.del(delIdent.map(id => `identity:${id}`));
                            this.info(`Successfully deleted identities: ${delIdent.join(', ')} from Redis`);
                        } catch (redisErr) {
                            this.error(`Failed to delete identities: ${delIdent.join(', ')} from Redis: `, redisErr);
                        }
                    }
                }
                const res_ent = await this.userRepository.execute(`select * from enterprise where is_active = true and org_id = ${id}`)
                if (res_ent.length) {
                    await Promise.all([
                        this.userRepository.execute(`update enterprise set is_active = false where is_active = true and org_id = ${id}`),
                        ...res_ent.map((ent: any) => this.mgmtClientHandler.deleteConnection({ id: ent.connection_id }, { topMspId: orgDetails.top_msp_id }))
                    ])
                }

                this.s3fileManager.deleteObject(`${process.env.ORG_FOLDER}/image-${id}.png`)
                this.userRepository.execute(`delete
                            from "IdentitywithOrgVenue"
                                where org_id = ${id}`)

            }


            let vwhData: any = {};
            if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                this.debug(`${id}: Getting vwh data from topMspId: ${orgDetails?.top_msp_id}`)
                const vwhDataRes = await this.venueRepository.execute(`select capabilities->'vwh' as vwh from "Organization" where org_id = ${orgDetails?.top_msp_id} and is_active = true`)
                if (vwhDataRes.length) {
                    this.debug(`${id}: vwh data found: ${JSON.stringify(vwhDataRes)}`)
                    vwhData = { vwhOrgId: vwhDataRes[0].vwh.vwhOrgId, vwhVenueId: vwhDataRes[0].vwh.vwhVenueId }
                } else {
                    this.debug(`${id}: vwh data not found`)
                    vwhData = {};
                }
            }
            await this.organizationRepository.updateById(id, { isActive: false });

            await this.orgutil.deleteTosAndAcceptances(id, identitiesToBeDeleted, false)

            this.debug(`${id}: soft deleted org`)
            if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID || orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                await this.venueRepository.updateAll({ isActive: false }, { orgId: id });
                this.debug(`${id}: soft deleted all venues of given org`)
            }

            if (orgDetails.org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const apiKeysToDelete = await this.venueRepository.execute(`select api_id from "APIKey" where org_id = ${id} and is_active = true`) as any[];
                await this.venueRepository.execute(`update "APIKey" set is_active = false where org_id = ${id}`);
                this.debug(`${id}: soft deleted all api keys of given org`)

                // Delete API key cache from Redis
                if (apiKeysToDelete.length > 0) {
                    try {
                        this.info(`Deleting api keys: ${apiKeysToDelete.map((k: any) => k.api_id).join(', ')} from Redis`);
                        await this.redisClientHandler.del(apiKeysToDelete.map((k: any) => `api_key:${k.api_id}`));
                        this.info(`Successfully deleted api keys from Redis for org ${id}`);
                    } catch (redisErr) {
                        this.error(`Failed to delete api keys from Redis for org ${id}: `, redisErr);
                    }
                }
                await this.organizationRepository.execute(`
                        with child as(
                            select count(*)::integer as "child" from "Organization" where parent_org_id = ${orgDetails.parent_org_id} and is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                            )
                            
                            update "Organization"
                            set leaf_node = true
                            where org_id = ${orgDetails.parent_org_id} and exists(select 1 from child where child = 0)
                            `)
            }

            let result = {
                org: orgDetails, kafkaOrgPayload: {
                    orgId: id,
                    parentOrgId: orgDetails.parent_org_id,
                    orgTypeId: orgDetails.org_type_id,
                    parentPath: orgDetails.parent_path,
                    topMspId: orgDetails.top_msp_id,
                    mspId: orgDetails.msp_id,
                    ...vwhData
                },
            };
            if (triggerInfo.kafkaOrg) {
                const kafkaPartitionKey = result.kafkaOrgPayload.mspId + '';
                await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                    identityId,
                    [{
                        key: kafkaPartitionKey,
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_ORG,
                                data: result.kafkaOrgPayload
                            }
                        })
                    }])
                this.producer.send(KAFKA.TOPIC.SESSION,
                    identityId,
                    [{
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                data: { orgId: result?.kafkaOrgPayload?.orgId },
                            },
                        })
                    }]
                );
            }

            return result;

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    async _hardDeleteOrgs(id: number, _orgDetails: any) {
        const identId = this.currentUser.identityId!;

        try {

            if (this.currentUser.permissionId == id) {
                this.error(`Trying to delete self organization ${this.currentUser.permissionId}`);
                Util.throwCustomError(
                    405,
                    ErrorMessage.SELF_ORGANIZATION_DELETE,
                    ErrorCode.SELF_ORGANIZATION_DELETE,
                )
            }
            let orgDetails: any = _orgDetails ? _orgDetails : await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId, id, ['auth0_org_id', 'tip_entity_id', 'parent_org_id', 'leaf_node', 'mfa', 'org_type_id', 'top_msp_id', 'parent_path','capabilities', 'msp_id']);
            if (!orgDetails) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            if (!_orgDetails && orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                this.debug(`Cannot hard delete virtual warehouse organization by a user ${id}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }
            if (!orgDetails.leaf_node) {
                this.error(`Child organization is present within this org`)
                Util.throwCustomError(
                    405,
                    ErrorMessage.SUB_ORGANIZATION_PRESENT,
                    ErrorCode.SUB_ORGANIZATION_PRESENT,
                )
            }

            let identitiesToBeDeleted: string[] = [];

            if (orgDetails.org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {

                const userList: any = await this.userRepository.execute(`

            with list as( select idn.identity_id, idn.auth0_identity_id,idn.top_msp_id
                from "Identity" idn  
                join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${id}
                )
                group by iro.org_id, idn.identity_id),
				list_with_org as (
				select idn.identity_id,idn.auth0_identity_id,idn.top_msp_id,  min(coalesce(iro.org_id, 0)) as action,
					(select array_agg(u) from (select unnest(array_agg(distinct iro.org_id)) as u) un where u is not null)  as orgs
                from list idn  
                left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and iro.org_id != ${id}
                )
                group by idn.identity_id, idn.auth0_identity_id,idn.top_msp_id

				)
				select identity_id,auth0_identity_id, list_with_org.top_msp_id, action, bool_or((capabilities->'mfa'->>'ok')::boolean) as mfa from list_with_org
					join "Organization" org
					on (orgs is null or (org.org_id = any(list_with_org.orgs) and is_active = true))
			group by identity_id, auth0_identity_id,action,list_with_org.top_msp_id

            `)
                let delIdent: string[] = []
                if (userList.length) {
                    const delUserAuth: { auth0_identity_id: string, top_msp_id: number }[] = userList.filter((it: any) => it.action == 0).map((it: any) => { return { auth0_identity_id: it.auth0_identity_id, top_msp_id: it.top_msp_id } })//.map((it: any) => it.auth0_identity_id)

                    const unassignAuth: string[] = userList.filter((it: any) => it.action != 0).map((it: any) => it.auth0_identity_id)
                    delIdent = userList.filter((it: any) => it.action == 0).map((it: any) => it.identity_id)
                    identitiesToBeDeleted = delIdent
                    //const delRelIdent: string[] = userList.map((it: any) => it.identity_id)

                    const mfaIdentity: { auth0_identity_id: string, top_msp_id: number }[] = orgDetails.capabilities?.mfa?.ok ? userList.filter((it: any) => it.action != 0 && !it.mfa).map((it: any) => { return { auth0_identity_id: it.auth0_identity_id, top_msp_id: it.top_msp_id } }) : [];

                    let finalDelete: any = await Promise.all([
                        this.mgmtClientHandler.deleteMultipleUsers(delUserAuth),
                        this.orgutil.updateMFAOnIdentities(mfaIdentity, { use_mfa: false })

                    ]);
                    /*
                    this.orgutil.deleteMultipleUsers(delIdent),
                        this.organizationRepository.execute(`
                        delete from "IdentityRolewithOrg"
                        where org_id = ${id}`)
                    */
                    if (finalDelete[0].error) {
                        this.error(`Error Auth0 deleteUser: ${Util.stringifyError(finalDelete[0].error)}`);
                        Util.throwAuth0Error(finalDelete[0].error);
                    }

                    delIdent.map((identityId: string) => this.s3fileManager.deleteObject(`${process.env.IDENTITY_FOLDER}/image-${identityId}.png`))
                    
                    // Delete identities from Redis
                    if (delIdent.length > 0) {
                        try {
                            this.info(`Deleting identities: ${delIdent.join(', ')} from Redis`);
                            await this.redisClientHandler.del(delIdent.map(id => `identity:${id}`));
                            this.info(`Successfully deleted identities: ${delIdent.join(', ')} from Redis`);
                        } catch (redisErr) {
                            this.error(`Failed to delete identities: ${delIdent.join(', ')} from Redis: `, redisErr);
                        }
                    }
                }
                const res_ent = await this.userRepository.execute(`select * from enterprise where is_active = true and org_id = ${id}`)
                if (res_ent.length) {
                    await Promise.all([
                        this.userRepository.execute(`delete from enterprise where is_active = true and org_id = ${id}`),
                        ...res_ent.map((ent: any) => this.mgmtClientHandler.deleteConnection({ id: ent.connection_id }, { topMspId: orgDetails.top_msp_id }))
                    ])
                }

                await Promise.all(
                    [this.organizationRepository.execute(`
                    delete from "IdentityRolewithOrg"
                    where org_id = ${id}`
                    ),
                    this.userRepository.execute(`delete
            from "IdentitywithOrgVenue"
                where org_id = ${id}`)])
                await this.orgutil.deleteMultipleUsers(delIdent, true)
            }
            if (orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID || orgDetails.org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                await this.venueRepository.deleteAll({ orgId: id })
            }
            if (orgDetails.org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const apiKeysToDelete = await this.organizationRepository.execute(`select api_id from "APIKey" where org_id = ${id}`) as any[];
                await this.organizationRepository.execute(`delete from "APIKey" where org_id = ${id}`)

                // Delete API key cache from Redis
                if (apiKeysToDelete.length > 0) {
                    try {
                        this.info(`Deleting api keys: ${apiKeysToDelete.map((k: any) => k.api_id).join(', ')} from Redis`);
                        await this.redisClientHandler.del(apiKeysToDelete.map((k: any) => `api_key:${k.api_id}`));
                        this.info(`Successfully deleted api keys from Redis for org ${id}`);
                    } catch (redisErr) {
                        this.error(`Failed to delete api keys from Redis for org ${id}: `, redisErr);
                    }
                }
            }
            await this.organizationRepository.deleteById(id);

            await this.orgutil.deleteTosAndAcceptances(id, identitiesToBeDeleted, true)

            if (orgDetails.org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                await this.organizationRepository.execute(`
                            with child as(
                                select count(*)::integer as "child" from "Organization" where parent_org_id = ${orgDetails.parent_org_id} and is_active = true and org_type_id != ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}
                                )
                                
                                update "Organization"
                                set leaf_node = true
                                where org_id = ${orgDetails.parent_org_id} and exists(select 1 from child where child = 0)
                                `)
            }

            await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                identId,
                [{
                    key: orgDetails.msp_id + ':' + orgDetails.org_id,
                    value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.HARD_DELETE_ORG,
                            data: {
                                orgId: id,
                                parentOrgId: orgDetails.parent_org_id,
                                orgTypeId: orgDetails.org_type_id,
                                parentPath: orgDetails.parent_path,
                                topMspId: orgDetails.top_msp_id
                            }
                        }
                    })
                }])
            this.producer.send(KAFKA.TOPIC.SESSION,
                identId,
                [{
                    value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                            data: { orgId: id },
                        },
                    })
                }]
            );
            this.s3fileManager.deleteObject(`${process.env.ORG_FOLDER}/image-${id}.png`)



        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }
    async hardDeleteOrgs(id: number) {
        const identId = this.currentUser.identityId!;

        try {

            if (this.currentUser.permissionId == id) {
                this.error(`Trying to delete self organization ${this.currentUser.permissionId}`);
                Util.throwCustomError(
                    405,
                    ErrorMessage.SELF_ORGANIZATION_DELETE,
                    ErrorCode.SELF_ORGANIZATION_DELETE,
                )
            }
            let orgDetails: any = await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId, id, ['auth0_org_id', 'tip_entity_id', 'parent_org_id', 'leaf_node', 'mfa', 'org_type_id', 'level', 'top_msp_id', 'parent_path','capabilities', 'msp_id']);
            if (!orgDetails) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }


            if (!orgDetails.leaf_node) {
                this.error(`Child organization is present within this org`)
                Util.throwCustomError(
                    405,
                    ErrorMessage.SUB_ORGANIZATION_PRESENT,
                    ErrorCode.SUB_ORGANIZATION_PRESENT,
                )
            }


            if (orgDetails?.level == 2) {
                const vwh_org = await this.organizationRepository.execute(`select org_id, level, tip_entity_id, parent_org_id, leaf_node, mfa, org_type_id, top_msp_id, parent_path,capabilities, msp_id from "Organization" where parent_org_id = ${id} and is_active = true and org_type_id = ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}`)
                if (!vwh_org?.length) {
                    this.warn("Could not find virtual warehouse org of the given organization: " + id)
                } else {
                    await this.venueRepository.execute(`delete from "Venue" where org_id = ${vwh_org[0].org_id}`)
                    this.debug(`hardDeleteOrgs: hard deleted venues of virtual warehouse ` + vwh_org[0].org_id)
                    await this.venueRepository.execute(`delete from "Organization" where org_id = ${vwh_org[0].org_id}`)
                    this.debug(`hardDeleteOrgs: hard deleted virtual warehouse org ` + vwh_org[0].org_id)
                    await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                        identId,
                        [{
                            key: vwh_org[0].msp_id + ':' + vwh_org[0].org_id,
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.HARD_DELETE_ORG,
                                    data: {
                                        orgId: vwh_org[0].org_id,
                                        parentOrgId: vwh_org[0].parent_org_id,
                                        orgTypeId: vwh_org[0].org_type_id,
                                        parentPath: vwh_org[0].parent_path,
                                        topMspId: vwh_org[0].top_msp_id
                                    }
                                }
                            })
                        }])

                    this.producer.send(KAFKA.TOPIC.SESSION,
                        identId,
                        [{
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                    data: { orgId: vwh_org[0].org_id },
                                },
                            })
                        }]
                    );
                }
            }

            await this._hardDeleteOrgs(id, orgDetails);
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    getAuthId(userList: Identity[]): string[] {
        return userList.map((d) => d.auth0UserId);
    }
    getUserId(userList: Identity[]): string[] {
        return userList.map((d) => (d.identityId ? d.identityId : ""));
    }
    validateAddress(address: any): string {
        if (!address.addressLine) {
            return "Cannot be empty addressline";
        } else if (typeof address.addressLine != "string") {
            return "Invalid type of addressline";
        }
        if (!address.state) {
            return "Cannot be empty state";
        } else if (typeof address.state != "string") {
            return "Invalid type of state";
        }
        if (!address.city) {
            return "Cannot be empty city";
        } else if (typeof address.city != "string") {
            return "Invalid type of city";
        }
        if (!address.zipCode) {
            return "Cannot be empty zipCode";
        } else if (typeof address.zipCode != "string") {
            return "Invalid type of zipCode";
        }
        const keys = Object.keys(address);
        if (keys.length > 4) {
            return "Addtional fields are not allowed";
        }
        return "";
    }

}

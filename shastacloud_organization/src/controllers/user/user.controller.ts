/***
 * 
 * Controller class for user
 * @file user.controller.ts
 * @description create, update, fetch and delete user.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    repository
} from '@loopback/repository';
import {
    del,
    get,
    param, post, put, requestBody,
    response,
    tags,
} from '@loopback/rest';
import { Identity, userIdPathProperty, userProperty, orgTypeIdProperty, orgTypeProperty, roleNameProperty, roleIdProperty, userNameProperty, emailProperty, dateProperty, organizationProperty, Role } from '../../models';
import { UserRepository } from '../../repositories';
import { OrgUtility } from '../../services';
import { BaseLogger } from '../../logging';
import { AWSBindings, KafkaBindings, S3ClientHandler, KafkaProducerHandler, Auth0Bindings, ManagementClientHandler, UserDataSample, EmailHandler, EmailBindings, UtilBindings, RoleCache,OrgTypeCache, CacheBindings, OrgCache, RedisBindings, RedisClientHandler } from '../../components';
import { ReaderDbDataSource } from '../../datasources';


@tags("APIs")
export class IdentityController extends BaseLogger {
    constructor(
        @repository(UserRepository)
        public userRepository: UserRepository,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(AWSBindings.S3_HANDLER)
        protected identityProfile: S3ClientHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(Auth0Bindings.MGMT_HANDLER)
        private mgmtClientHandler: ManagementClientHandler,
        @inject('services.org-utility') private orgutil: OrgUtility,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
        @inject(CacheBindings.ORG_TYPE_CACHE) private orgTypeCache: OrgTypeCache,
        @inject(EmailBindings.HANDLER) private emailHandler: EmailHandler,
        @inject(RedisBindings.CLIENT_HANDLER) private redisClientHandler: RedisClientHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.MANAGE] } })//create:user
    @post('/identity')
    @response(201, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: Util._objectWithoutProperties(userProperty, ['isActive', 'auth0UserId', 'roleId'])
                }
            }
        },
    })
    async create(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'IdentityRequest',
                        type: 'object',
                        required: ['email', 'roleIds', 'orgId'],
                        additionalProperties: false,
                        properties: Util._objectWithProperties(userProperty, ['email', 'userName', 'phone', 'roleIds', 'orgId', 'allVenues', 'venues'])
                    }
                },
            },
        })
        user: any,
    ): Promise<any | undefined> {
        const identId = this.currentUser.identityId as string;
        try {
            this.info(`Request Body: ${JSON.stringify(user)}`);
            if (!user) {
                this.error(`No body sent by user ${identId}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (user.userName != undefined && user.userName) {
                const isValidUserName = Util.validateUserName(user.userName)
                if (!isValidUserName) {
                    this.error(`Name: ${user.userName} should have only alpha-numeric characters`)
                    Util.throwCustomError(
                        422,
                        ErrorMessage.USER_NAME_VALID,
                        ErrorCode.USER_NAME_VALID,
                    )
                }
            }
            if (user.phone != undefined) {
                const isValidPhoneNumber = Util.isValidPhone(user.phone)
                if (!isValidPhoneNumber) {
                    this.error(`Phone number ${user.phone} is invalid for newuser`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_PHONENUMBER,
                        ErrorCode.INVALID_PHONENUMBER,
                    )
                }
            }
            user.email = user.email.toLowerCase()
            if (user.email == this.currentUser.email?.toLowerCase()) {
                this.error(`User ${user.email} can not invite itself`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.CANNOT_INVITE_ITSELF,
                    ErrorCode.CANNOT_INVITE_ITSELF,
                )
            }

            let orgDetails = await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId as number, user.orgId, ['org_type_id', 'display_name', 'mfa', 'capabilities', 'top_msp_id'])

            if (!this.orgutil.crossVerifyLevel(orgDetails.org_type_id) || orgDetails?.capabilities?.sso?.ok) {
                this.debug(`You don't have sufficient permissions`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ACCESS_IDENTITY,
                    ErrorCode.INVALID_ACCESS_IDENTITY,
                )
            }

            user.roleIds = Array.from(new Set(user.roleIds))
            if (!(await this.orgutil.roleVerify(orgDetails.org_type_id, user.roleIds))) {
                this.error(`Invalid role assigned to the user: ${user.roleIds}`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.INVALID_ROLE,
                    ErrorCode.INVALID_ROLE,
                )
            }
            if (user.roleIds.length == 1 && (await this.roleCache.isAdminRole(user.roleIds[0]))) {
                user.venues = []
                user.allVenues = true
            }

            if (user?.venues?.length > 0) {
                user.venues = Array.from(new Set(user.venues))
                user.allVenues = false
                await this.orgutil.verifyVenues(user.orgId, user.venues)
            } else {
                user.allVenues = true
            }

            user.roleName = await this.roleCache.getRoleName(user.roleIds)
            const userDomain = (() => {
                let arr = user.email?.split('@');
                return arr[arr.length - 1];
            })();
            const domainsAlreadyExist = await this.userRepository.execute(`select domains from enterprise where is_active = true and domains && Array['${userDomain}']`)
            if (domainsAlreadyExist?.length) {
                Util.throwCustomError(422, 'Invalid email received in the request', 'VALIDATION_FAILED' as any);
            }
            let queryExists = `
            with res as (
                select idn.identity_id,idn.name,idn.token,idn.auth0_identity_id, idn.org_id as default_org_id, 
                    iro.org_id, array_agg(role_id) as roleids
                    from "Identity" idn
                        left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                                idn.identity_id = iro.identity_id and idn.is_active = true 
                            )
                        where idn.email ilike '${user.email}' and idn.is_active = true
                        group by iro.org_id, idn.identity_id

            ),
            res_with_mfa as (
                select res.*,(capabilities->'mfa'->>'ok')::boolean as mfa from res
                    join "Organization" org
                    on (res.org_id = org.org_id)
            )
            select 
            identity_id,name,auth0_identity_id,default_org_id,token,bool_or(mfa) as mfa,
            jsonb_agg(jsonb_build_object('orgId',org_id, 'roleIds', roleids)) as "orgs"
            from res_with_mfa
            group by identity_id,auth0_identity_id,default_org_id,token,name
            `
            let identity = await this.userRepository.execute(queryExists)
            if (identity.length) {
                // Need add in other org
                identity = identity[0]
                identity.orgs = identity.orgs.filter((it: any) => it.orgId != null)
                    .map((it: any) => { return { orgId: it.orgId, roleIds: it.roleIds } })
                const addMFA: boolean = orgDetails.capabilities?.mfa?.ok ? !identity.mfa : false;
                if (identity.orgs.some((it: any) => it.orgId == user.orgId)) {
                    this.error(`Identity already exists in the system: ${user.email}`);
                    Util.throwCustomError(
                        409,
                        ErrorMessage.IDENTITY_FOUND,
                        ErrorCode.IDENTITY_FOUND + ErrorCode.AUTH0_OFFSET,
                    )
                }
                // Check if it is added in Shasta as p-admin

                if (user.orgId == CONSTANT.SHASTA_ORG_ID &&
                    (await this.roleCache.isAdminRole(user.roleIds[0]))) {
                    this.error(`For Platform-Admin, it must be only Part of Shasta organization, as it has other organization part  also: ${user.email}`)
                    Util.throwCustomError(
                        403, ErrorMessage.INVALID_PADMIN,
                        ErrorCode.INVALID_PADMIN
                    )
                }
                const adminRoleId = (await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.SHASTA.ID, {tag: 'admin'}))?.[0]?.roleId
                // Check if identity is already P-admin
                if (identity.orgs.some((it: any) => it.orgId == CONSTANT.SHASTA_ORG_ID && it.roleIds?.includes(adminRoleId))) {
                    this.error(`Identity already P-admin in the system: ${user.email}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.IDENTITY_ALREADY_PADMIN,
                        ErrorCode.IDENTITY_ALREADY_PADMIN,
                    )
                }
                let topMostOrgId = identity.default_org_id
                //Check if the identity lie in same hierarchy
                if (user.orgId != CONSTANT.SHASTA_ORG_ID && identity.default_org_id != CONSTANT.SHASTA_ORG_ID) {
                    let queryForHierarchy = `
                    WITH RECURSIVE OrgHierarchy AS (
                        SELECT org_id, parent_org_id
                        FROM public."Organization"
                        WHERE org_id=${user.orgId} and is_active=true
                        UNION ALL
                        SELECT o.org_id, o.parent_org_id
                        FROM public."Organization" o
                        INNER JOIN OrgHierarchy oh ON oh.parent_org_id = o.org_id
                      )
                      SELECT parent_org_id as permission_session_id  FROM OrgHierarchy where parent_org_id = ${identity.default_org_id} 
                    `
                    let res = await this.userRepository.execute(queryForHierarchy)
                    if (!res.length) {
                        queryForHierarchy = `
                        WITH RECURSIVE OrgHierarchy AS (
                            SELECT org_id, parent_org_id
                            FROM public."Organization"
                            WHERE org_id=${identity.default_org_id} and is_active=true
                            UNION ALL
                            SELECT o.org_id, o.parent_org_id
                            FROM public."Organization" o
                            INNER JOIN OrgHierarchy oh ON oh.parent_org_id = o.org_id
                          )
                          SELECT parent_org_id as permission_session_id  FROM OrgHierarchy where parent_org_id = ${user.orgId} 
                        `
                        res = await this.userRepository.execute(queryForHierarchy)
                        if (!res.length) {
                            Util.throwCustomError(403, ErrorMessage.IDENTITY_HIERARCHY, ErrorCode.IDENTITY_HIERARCHY)
                        }
                        topMostOrgId = user.orgId
                    }
                }
                if (user.orgId == CONSTANT.SHASTA_ORG_ID) {
                    topMostOrgId = user.orgId
                }

                let list = user.roleIds.map((it: any) => `(${it}, ${user.orgId}, '${identity.identity_id}', ${user?.allVenues || false})`)
                let queryBridge = `
                    insert into "IdentityRolewithOrg"(role_id,org_id, identity_id, all_venues)
                    values
                    ${list.join(',')}
                    `

                identity.orgs.push({ "orgId": user.orgId, allVenues: user?.allVenues || false })


                await this.userRepository.execute(queryBridge)
                
                if (user?.venues?.length > 0) {
                    try {
                        await this.orgutil.insertAssignedVenues(user.orgId, identity.identity_id, user.venues)
                    } catch (e) {
                        let delQuery = `
                        delete from "IdentityRolewithOrg"
                        where org_id = ${user.orgId} and identity_id = '${identity.identity_id}'
                    `
                        this.userRepository.execute(delQuery)
                        throw e
                    }

                }
                let nameChanged = false
                let user_data = {
                    "email": user.email,
                    "org_name": orgDetails.display_name,
                    "user_role": user.roleName,
                    "username": user.userName,
                    "token": identity.token,
                    "base": process.env.BASE_URL
                }
                let nameChangedObj = {}
                if (user.userName != identity.name || topMostOrgId != identity.default_org_id) {
                    nameChanged = true
                    nameChangedObj = { name: user.userName }
                    await this.userRepository.updateById(identity.identity_id, { userName: user.userName, orgId: topMostOrgId })
                    
                    // Update identity information in Redis when username changes
                    if (user.userName != identity.name) {
                        try {
                            this.info(`Updating identity:${identity.identity_id} in Redis`);
                            await this.redisClientHandler.hSet(`identity:${identity.identity_id}`, {
                                identity: identity.identity_id,
                                email: identity.email,
                                user_name: user.userName
                            });
                            this.info(`Successfully updated identity:${identity.identity_id} in Redis`);
                        } catch (redisErr) {
                            this.error(`Failed to update identity:${identity.identity_id} in Redis: `,redisErr);
                        }
                    }
                }
                this.emailHandler.send(user_data, CONSTANT.EMAIL.INVITE_USER, { topMspId: orgDetails.top_msp_id });

                this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                    identId,
                    [{
                        key: identity.identity_id,
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.ADD_ON_IDENTITY,
                                data: {
                                    identityId: identity.identity_id,
                                    orgId: user.orgId,
                                    ...nameChangedObj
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
                                category: KAFKA.CATEGORY.REMOVE_SESSION,
                                data: {
                                    identityId: identity.identity_id
                                }
                            }
                        })
                    }])


                user.identityId = identity.identity_id
                user.blocked = false
                if (addMFA) {
                    this.mgmtClientHandler.updateUser({ id: identity.auth0_identity_id, app_metadata: { use_mfa: true } }, { topMspId: orgDetails.top_msp_id })
                }
                return user
            } else {

                // Fresh creation
                user.userName = user.userName ? user.userName.replace(/\s\s+/g, ' ') : Util.emailToName(user.email);
                let userData: any = { app_metadata: {} }
                userData.email = user.email;
                userData.name = user.userName ? user.userName : user.email;
                userData.password = Util.generatePassword();
                if (orgDetails.capabilities?.mfa?.ok) {
                    userData.app_metadata = { "use_mfa": true }
                }
                userData.app_metadata.is_reset_password_on_first_login = true;

                let newUser = await this.mgmtClientHandler.createUser(userData, { topMspId: orgDetails.top_msp_id });
                if (newUser.error) {
                    this.error(`Error in creating new user at Auth0: ${Util.stringifyError(newUser.error)}`)
                    if (newUser.error?.statusCode == 409) {
                        this.error(`Identity Found: ${user.email}`);
                        Util.throwCustomError(
                            409,
                            ErrorMessage.IDENTITY_FOUND,
                            ErrorCode.IDENTITY_FOUND + ErrorCode.AUTH0_OFFSET,
                        )
                    } else {
                        Util.throwAuth0Error(newUser.error);
                    }
                }
                user.auth0UserId = newUser.data.user_id;
                user.topMspId = orgDetails.top_msp_id;
                let body: any = { ...Util._objectWithProperties(user, ['orgId', 'auth0UserId', 'email', 'userName', 'phone', 'topMspId']), token: Util.generatePassword({ special: false }) }

                try {

                    let _newUser: any = await this.userRepository.create(body);
                    
                    let list = user.roleIds.map((it: any) => `(${it}, ${user.orgId}, '${_newUser.identityId}', ${user?.allVenues || false})`)
                    let queryBridge = `
                    insert into "IdentityRolewithOrg"(role_id,org_id, identity_id, all_venues)
                    values
                    ${list.join(',')}
                    `
                    try {
                        await this.userRepository.execute(queryBridge)
                        if (user?.venues?.length > 0) {
                            try {
                                await this.orgutil.insertAssignedVenues(user.orgId, _newUser.identityId, user.venues)
                            } catch (e) {
                                let delQuery = `
                                delete from "IdentityRolewithOrg"
                                where org_id = ${user.orgId} and identity_id = '${identity.identity_id}'
                            `
                                this.userRepository.execute(delQuery)
                                throw e
                            }

                        }
                        // _newUser.role = user.roleName
                        _newUser.orgId = user.orgId
                        _newUser.roleIds = user.roleIds
                        let user_data = {
                            "email": user.email,
                            "org_name": orgDetails.display_name,
                            "user_role": user.roleName,
                            "username": user.userName,
                            "password": userData.password,
                            "token": _newUser.token,
                            "base": process.env.BASE_URL
                        }
                        this.emailHandler.send(user_data, CONSTANT.EMAIL.NEW_INVITE_USER, { topMspId: orgDetails.top_msp_id });

                        this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                            identId,
                            [{
                                key: _newUser.identityId,
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.CREATE_IDENTITY,
                                        data: {
                                            identityId: _newUser.identityId,
                                            name: _newUser.userName,
                                            email: _newUser.email,
                                            phone: _newUser.phone,
                                            orgId: _newUser.orgId,
                                        }
                                    }
                                })
                            }])

                        // Store identity information in Redis
                        try {
                            this.info(`Caching identity:${_newUser.identityId} in Redis`);
                            await this.redisClientHandler.hSet(`identity:${_newUser.identityId}`, {
                                identity: _newUser.identityId,
                                email: _newUser.email,
                                user_name: _newUser.userName
                            });
                            this.info(`Successfully cached identity:${_newUser.identityId} in Redis`);
                        } catch (redisErr) {
                            this.error(`Failed to cache identity:${_newUser.identityId} in Redis: `,redisErr);
                        }

                        let identitydata = Util._objectWithoutProperties(_newUser, ['isActive', 'auth0UserId', 'token'])
                        if (!identitydata.phone) {
                            identitydata.phone = null;
                        }
                        if (!identitydata.lastLogin) {
                            identitydata.lastLogin = null;
                        }
                        return Util._objectWithoutProperties(_newUser, ['isActive', 'auth0UserId', 'token'])
                    } catch (e) {
                        await this.userRepository.execute(`delete from "Identity" where identity_id = ${_newUser.identityId}`)
                        throw e
                    }

                } catch (e) {
                    await this.mgmtClientHandler.deleteUser({ id: user.auth0UserId }, { topMspId: user.topMspId })
                    throw e
                }

            }

        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }

    }



    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [], } })
    @get('/identity')
    @response(200, {
        description: 'Identity model instances',
        content: {
            'application/json': {
                schema: {
                    title: 'IdentityResponse',
                    type: 'object',
                    properties: {
                        identityId: {
                            type: 'string'
                        },
                        userName: userNameProperty,
                        email: emailProperty,
                        roles: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    role: roleNameProperty,
                                    custom: {
                                        type: 'boolean',
                                        default: false
                                    },
                                    roleId: roleIdProperty
                                }
                            }
                        },
                        orgTypeId: {
                            type: 'integer',
                            default: 1
                        },
                        isCustomRole: {
                            type: 'boolean',
                            default: false
                        },
                        customPermission: {
                            type: 'boolean',
                            default: false
                        },
                        systemPermission: {
                            type: 'object'
                        },
                        sessionId: {
                            type: 'integer'
                        },
                        orgs: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    orgId: {
                                        type: 'integer'
                                    },
                                    allVenues: {
                                        type: 'boolean'
                                    }
                                }
                            }
                        },
                        venues: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    venueId: {
                                        type: 'integer'
                                    },
                                    permissions: {
                                        type: 'object'
                                    }
                                }
                            }
                        },
                        permissionId: {
                            type: 'integer'
                        },
                        orgId: {
                            type: 'integer'
                        },
                        heirarchy: {
                            type: 'integer'
                        },
                        allVenues: {
                            type: 'boolean'
                        },
                        organization: {
                            type: 'object',
                            properties: {
                                ...Util._objectWithoutProperties(organizationProperty, ['isActive', 'auth0UserId'])
                            }
                        },
                        orgType: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    orgTypeId: orgTypeIdProperty,
                                    orgType: orgTypeProperty
                                }
                            }
                        },
                        systemRoles: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    roleId: roleIdProperty,
                                    role: roleNameProperty,
                                    orgTypeId: orgTypeIdProperty,
                                    description: {
                                        type: 'string'
                                    }
                                }
                            }
                        },
                        defaultView: {
                            type: 'string'
                        }
                    }
                }
            }
        }
    })
    async find(
    ): Promise<any> {
        try {
            if (this.currentUser.identityId) {
                let query = `
                select 
                org.org_id as "orgId" ,
                org.parent_org_id as "parentOrgId",
                org.display_name as "orgDisplayName",
                        org.state,
                        org.billing_recipients as "billingRecipients",
                        org.billing_contact as "billingContact",
                        org.phone,
                        org.billing_address as "billingAddress",
                        org.org_type_id as "orgTypeId",
                        org.leaf_node as "leafNode",
                        org.notes,
                        org.level,
                        org.ols_enable as  "OLSEnable",
                        org.third_party_enable as "thirdPartyEnable",
                        org.lidar_scan as "lidarScan",
                        org.mfa,
                        org.reason,
                        org.top_msp_id as "topMspId",
                        org.msp_id as "mspId",
                        org.vxlan as  "vxLAN",
                        org.marketplace_enable as "marketplaceEnable",
                        org.address as "orgAddress",
                        org.capabilities
                        from "Organization" org where org_id = '${this.currentUser.sessionId}' and is_active = true
                `
  
                let org = await this.readerDataSource.execute(query)

                if (!org.length) {
                    this.error(`No organization found with org id ${this.currentUser.sessionId}`);
                    Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
                }
                let parentInfo = { mspId: org[0].mspId, parentOrgName: org[0].orgDisplayName }
                let promiseFun = [];
                if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(org[0].orgTypeId)) {
                    promiseFun.push(this.readerDataSource.execute(`select display_name as "parentOrgName" from "Organization" where org_id = ${org[0].mspId} and is_active = true`))
                } else {
                    promiseFun.push(Promise.resolve([] as any))
                }
                if (
                    !org[0].capabilities?.vwh?.ok &&
                    [CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.MSP.ID].includes(org[0].orgTypeId) &&
                    this.currentUser.level < 3) {

                    const vwhData = await this.orgCache.get(org[0].topMspId)
                    if(vwhData?.vwh){
                        org[0].capabilities.vwh = vwhData.vwh;
                    }
                }
                const [parentOrg] = await Promise.all(promiseFun);
                if (parentOrg?.length) {
                    parentInfo = { ...parentInfo, ...parentOrg[0] }
                }

                let orgTypeId = org[0].orgTypeId
                let data = {
                    ...Util._objectWithProperties(this.currentUser, ['identityId', 'userName', 'email', 'roleName', 'roles', 'orgTypeId', 'isCustomRole', 'customPermission', 'systemPermission', 'sessionId', 'permissionId', 'orgs', 'venues', 'phone', 'topMspId', 'level']),
                    ...parentInfo,
                    orgId: this.currentUser.defaultOrgId,
                    allVenues: this.currentUser.allVenues,
                    organization: org.length ? org[0] : null,
                    orgType: await this.orgTypeCache.getOrgTypeAll(orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID ? CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID : 0),
                    systemRoles: await this.roleCache.getRolesByOrg(orgTypeId || 0, { excludeFields: ['custom'] }),
                }
                data.editableIdentity = this.currentUser?.auth0IdentityId.includes('auth0|')

                data.venues = data.venues.map((venue: any) => {
                    let _venue = JSON.parse(JSON.stringify(venue));
                    _venue.permissions = this.convertArrayToJSON(_venue?.permissions || [])
                    return _venue
                })
                data.orgs = data.orgs.map((org: any) => {
                    return Util._objectWithoutProperties(org, ['children'])
                })
                data.systemPermission = Util.converPermissionToJson(data.systemPermission, org[0].orgTypeId, org[0]?.capabilities)
                data.defaultView = Util.defaultDashboard(data.systemPermission, org[0]?.marketplaceEnable || false)
                const isMSPAdmin = (this.currentUser as any)?.isMSPAdmin || (this.currentUser as any)?.isShasta;
                
                // If NOT MSP-Admin → disable ucentral_tools
                if (!isMSPAdmin) {
                    if (data.organization?.capabilities?.ucentral_tools) {
                        data.organization.capabilities.ucentral_tools.ok = false
                    }
                }
                return data
            } else {
                this.debug(`Identity not found`);
                Util.throwCustomError(404, ErrorMessage.IDENTITY_NOT_FOUND, ErrorCode.IDENTITY_NOT_FOUND)
            }

        } catch (e) {
            this.error(`Error `,e)
            Util.throwInternalError(e)
        }
    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
    @get('/identity/{id}')
    @response(200, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    title: 'IdentityResponse',
                    properties: Util._objectWithoutProperties(userProperty, ['isActive', 'auth0UserId', 'createdAt', 'updatedAt']),
                }
            },
        },
    })
    async findById(
        @param(userIdPathProperty) id: string,
    ): Promise<Identity | undefined | null> {
        try {
            if (this.currentUser.identityId != id && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.VIEW)) {
                this.error(`You are not authorized to perform this operation`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ACCESS,
                    ErrorCode.INVALID_ACCESS,
                )
            }
            let identity = await this.orgutil.verifyIdentityIdwithDetails(id);
            if (!identity) {
                this.error(`Invalid Identity: ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            identity.blocked = false
            const mfaUser = await this.mgmtClientHandler.getUserMFA({id: identity.auth0IdentityId}, { topMspId: identity.topMspId })
            if(mfaUser?.data?.length){
                identity.mfa = mfaUser?.data.filter((it: {type: string, confirmed: boolean}) => it.type == 'totp' && it.confirmed == true)
                    .map((it: any) => {
                        return {
                                type: it.type,
                                confirmed: it.confirmed,
                                createdAt: it.created_at,
                                lastAuthAt: it.last_auth_at
                        }
                    });
            }
            let venues = await this.readerDataSource.execute(`
            select iov.venue_id as "venueId",
                name as "venueName",
                permissions
                from "IdentitywithOrgVenue" iov
                inner join (select venue_id, name from "Venue" where is_active = true and org_id = ${this.currentUser.sessionId} ) venue
                on venue.venue_id = iov.venue_id
                where identity_id = '${id}' and org_id = ${this.currentUser.sessionId}
            `)
            identity.venues = venues.map((venue: any) => {
                venue.permissions = this.convertArrayToJSON(venue?.permissions || [])
                return venue
            })
            identity.editableIdentity = identity?.auth0IdentityId.includes('auth0|')
            return Util._objectWithoutProperties(identity, ['auth0IdentityId'])
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
    @put('/identity/{id}')
    @response(200, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: Util._objectWithoutProperties(userProperty, ['isActive', 'auth0UserId']),
                }
            },
        },
    })
    async updateById(
        @param(userIdPathProperty) id: string,
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'IdentityUpdate',
                        type: 'object',
                        additionalProperties: false,
                        properties: {
                            ...Util._objectWithProperties(userProperty, ['userName', 'email', 'phone', 'roleIds', 'allVenues', 'venues']),
                            password: {
                                type: 'string',
                                description: 'Password',
                                minLength: 1,
                            }
                        }
                    },
                },
            },
        })
        user: any
    ): Promise<Identity | undefined | null> {
        const identId = this.currentUser.identityId!;
        try {
            if (!user) {
                this.error(`No body sent by user ${identId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            this.info(`Request Body: ${JSON.stringify(Util._objectWithoutProperties(user, ['password']))}`);
            if (this.currentUser.identityId != id && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.UPDATE)) {
                this.debug(`You are not authorized to perform this operation`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ACCESS,
                    ErrorCode.INVALID_ACCESS,
                )
            }
            if (user && Object.keys(user).length == 0) {
                this.error(`No user details sent by user ${identId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.IDENTITY_DETAILS_NOT_FOUND,
                    ErrorCode.IDENTITY_DETAILS_NOT_FOUND,
                )
            }
            if (user.userName != undefined && user.userName) {
                const isValidUserName = Util.validateUserName(user.userName)
                if (!isValidUserName) {
                    this.error(`Name: ${user.userName} should have only alpha-numeric characters`)
                    Util.throwCustomError(
                        422,
                        ErrorMessage.USER_NAME_VALID,
                        ErrorCode.USER_NAME_VALID,
                    )
                }
            }

            if (user.phone != undefined) {
                const isValidPhoneNumber = Util.isValidPhone(user.phone)
                if (!isValidPhoneNumber) {
                    this.error(`Phone Number invalid for user ${id}`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_PHONENUMBER,
                        ErrorCode.INVALID_PHONENUMBER,
                    )
                }
            }
            if (user?.email) {
                user.email = user.email.toLowerCase();
            }
            //  return user

            let userDetails: any = await this.orgutil.verifyIdentityIdwithDetails(id);

            if (!userDetails) {
                this.error(`Verification failed: Invalid UserId ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            const isEnterpriseUser = !userDetails?.auth0IdentityId.includes('auth0|');
            if (isEnterpriseUser) {
                delete user.userName;
                delete user.email;
                delete user.phone
                delete user.password
            }
            let _password = undefined
            if (user.password != undefined) {
                try {
                    _password = user.password
                    if (!_password) {
                        this.error(`Invalid password: ${user.password}`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.INVALID_PASSWORD,
                            ErrorCode.INVALID_PASSWORD,
                        )
                    }
                    else if (_password.length < 8) {
                        this.error(`Password: ${user.password} minimum length must be 8`)
                        Util.throwCustomError(
                            400,
                            ErrorMessage.PASSWORD_REQUIREMENT,
                            ErrorCode.PASSWORD_REQUIREMENT,
                        )
                    }
                } catch (e) {

                    this.error(`Error : ${e}`)
                    throw e
                }

            }
            user.roleIds = Array.from(new Set(user?.roleIds || []))
            if (user.roleIds.length) {
                if (this.currentUser.identityId == id) {
                    this.error(`User with id: ${id} can not update the role by itself`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.CANNOT_UPDATE_ROLE_ITSELF,
                        ErrorCode.CANNOT_UPDATE_ROLE_ITSELF
                    )
                }
                if (!userDetails?.editableRoles) {
                    this.error(`User with id: ${id} cannot edit the roles`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.CANNOT_UPDATE_ROLE,
                        ErrorCode.CANNOT_UPDATE_ROLE
                    )
                }
                const _roleInfo = await this.roleCache.getRole(userDetails.roleIds[0])
                let orgType = _roleInfo ? await this.orgTypeCache.getOrgType(_roleInfo.orgTypeId) : undefined
                if (!orgType) {
                    this.error(`Invalid Role: ${userDetails.roleIds[0]}`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_ROLE,
                        ErrorCode.INVALID_ROLE,
                    )
                }
                if (!(await this.orgutil.roleVerify(orgType.orgTypeId!, user.roleIds))) {
                    this.error(`Invalid Roles: ${user.roleIds}`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_ROLE,
                        ErrorCode.INVALID_ROLE,
                    )
                }
                if (user.roleIds.length == 1 && (await this.roleCache.isAdminRole(user.roleIds[0]))) {
                    user.venues = []
                    user.allVenues = true
                }

            }


            let _h = await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId as number, this.currentUser.sessionId as number)
            if (!_h) {
                this.error(`Invalid organization with org id ${this.currentUser.sessionId}`);
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!isEnterpriseUser && (user.userName || user.email || _password)) {
                if (user.userName)
                    user.userName = user.userName.replace(/\s\s+/g, ' ')
                let data = { 'name': user.userName, password: _password, 'email': _password ? undefined : user.email, 'nickname': user.userName }
                let resFromAuth: MAPI = await this.mgmtClientHandler.updateUser({ id: userDetails.auth0IdentityId, ...data }, { topMspId: userDetails.topMspId });
                if (resFromAuth.error) {
                    this.error(`Error from Auth0 for user ${id}: ${Util.stringifyError(resFromAuth.error)}`)
                    Util.throwAuth0Error(resFromAuth.error)
                }
            }
            if (user?.venues && user?.venues?.length > 0) {
                user.venues = Array.from(new Set(user.venues))
                user.allVenues = false
                await this.orgutil.verifyVenues(userDetails.orgId, user.venues)
            }
            const changeAllVenues = user.allVenues !== undefined && user.allVenues != userDetails.allVenues
            if ((changeAllVenues || user?.venues != undefined) && this.currentUser.identityId == id) {
                this.error(`User with id: ${id} can not update the role by itself`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.CANNOT_UPDATE_ROLE_ITSELF,
                    ErrorCode.CANNOT_UPDATE_ROLE_ITSELF
                )
            }
            if (!changeAllVenues) {
                user.allVenues = userDetails.allVenues
            }
            if (user?.roleIds.length) {
                const adminRoleId = (await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.SHASTA.ID, {tag: 'admin'}))?.[0]?.roleId
                if (this.currentUser.sessionId == CONSTANT.SHASTA_ORG_ID &&
                    user?.roleIds.includes(adminRoleId) && !userDetails?.roleIds?.includes(adminRoleId)) {
                    let queryForHierarchy = `
                        select count(distinct org_id) from "IdentityRolewithOrg" where  identity_id = '${id}'
                        `
                    const res = await this.userRepository.execute(
                        queryForHierarchy
                    )
                    if (res[0]?.count > 1) {
                        Util.throwCustomError(
                            403, ErrorMessage.INVALID_PADMIN,
                            ErrorCode.INVALID_PADMIN
                        )
                    }

                }

                let delQuery = `
                    delete from "IdentityRolewithOrg"
                    where org_id = ${this.currentUser.sessionId} and identity_id = '${id}'
                `
                let queryBridge = `
                    insert into "IdentityRolewithOrg"(role_id,org_id, identity_id, all_venues)
                    values
                    ${user.roleIds.map((it: any) => `(${it}, ${this.currentUser.sessionId}, '${id}', ${user.allVenues})`).join(',')}
                    `
                await this.userRepository.execute(delQuery)
                await this.userRepository.execute(queryBridge)

                userDetails.roleIds = user.roleIds
            } else if (changeAllVenues) {
                if (Array.isArray(user.venues) && !user.venues.length) {
                    await this.userRepository.execute(`delete
                        from "IdentitywithOrgVenue"
                        where identity_id = '${id}' and org_id = ${userDetails.orgId}`)
                }
                await this.userRepository.execute(`
                update "IdentityRolewithOrg"
                set all_venues = ${user.allVenues}
                where identity_id = '${id}' and org_id = ${this.currentUser.sessionId}`)
            }
            if (user?.venues != undefined) {
                let delVenueQuery = `
                delete from "IdentitywithOrgVenue"
                where org_id = ${userDetails.orgId} and identity_id = '${id}'
            `
                await this.userRepository.execute(delVenueQuery)

                await this.orgutil.insertAssignedVenues(userDetails.orgId, id, user.venues)

            }
            user.updatedAt = new Date()
            await this.userRepository.updateById(id, user);
            if (user?.venues != undefined || changeAllVenues || user?.roleIds.length || user.userName != userDetails.userName
                || user?.phone != userDetails?.phone) {
                this.producer.send(KAFKA.TOPIC.SESSION,
                    identId,
                    [{
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.REMOVE_SESSION,
                                data: {
                                    identityId: id
                                }
                            }
                        })
                    }])
            }

            const previousEmail = userDetails.email;
            const previousUserName = userDetails.userName;
            userDetails.email = user.email || userDetails.email
            userDetails.phone = user.phone || userDetails.phone
            userDetails.userName = user.userName || userDetails.userName
            userDetails.blocked = false

            // Update identity information in Redis when email or username is updated
            if (userDetails.email !== previousEmail || userDetails.userName !== previousUserName) {
                try {
                    this.info(`Updating identity:${id} in Redis`);
                    await this.redisClientHandler.hSet(`identity:${id}`, {
                        identity: id,
                        email: userDetails.email,
                        user_name: userDetails.userName
                    });
                    this.info(`Successfully updated identity:${id} in Redis`);
                } catch (redisErr) {
                    this.error(`Failed to update identity:${id} in Redis: `,redisErr);
                }
            }

            this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                identId,
                [{
                    key: id,
                    value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.UPDATE_IDENTITY,
                            data: {
                                identityId: id,
                                name: userDetails?.userName,
                                email: userDetails?.email,
                                phone: userDetails?.phone,
                            }
                        }
                    })
                }])

            return Util._objectWithoutProperties(userDetails, ['auth0IdentityId'])
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }
    }



    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.DELETE] } })
    @del('/identity/{id}')
    @response(204, {
        description: 'Identity DELETE success',
    })
    async deleteById(@param(userIdPathProperty) id: string): Promise<void> {
        const identId = this.currentUser.identityId as string;
        try {
            if (this.currentUser.identityId == id) {
                this.error(`User with id: ${id} can not delete itself`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.CANNOT_DELETE_ITSELF,
                    ErrorCode.CANNOT_DELETE_ITSELF,
                )
            }

            let orgDtails = await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId as number,
                this.currentUser.sessionId as number, ['auth0_org_id', 'mfa','capabilities'])
            if (!orgDtails) {
                this.error(`Invalid Organization: ${this.currentUser.sessionId}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            let query = `
            with res as (
                select idn.identity_id,idn.auth0_identity_id, idn.org_id as default_org_id, 
                    iro.org_id, top_msp_id
                    from "Identity" idn
                        left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                                idn.identity_id = iro.identity_id and idn.is_active = true 
                            )
                        where idn.identity_id = '${id}' and idn.is_active = true
                        group by iro.org_id, idn.identity_id,idn.auth0_identity_id
            
            ),
			res_with_mfa as (
            select res.*,(capabilities->'mfa'->>'ok')::boolean as mfa from res
                join "Organization" org
                on (res.org_id = org.org_id)
            )
            select 
            identity_id,auth0_identity_id,default_org_id, top_msp_id,
            jsonb_agg(jsonb_build_object('orgId',org_id, 'mfa', mfa)) as "orgs"
            from res_with_mfa
            group by   identity_id,auth0_identity_id,default_org_id, top_msp_id
            
            `
            let identity: any = await this.userRepository.execute(query)
            if (identity.length) {
                identity = identity[0]
                const delMFA: boolean = (orgDtails?.capabilities?.mfa?.ok && identity.orgs?.length > 1) ? !identity.orgs.filter((it: any) => it.orgId != this.currentUser.sessionId).some((it: any) => it.mfa) : false;
                identity.orgs = identity.orgs.filter((it: any) => it.orgId != null)
                    .map((it: any) => { return { orgId: it.orgId } })
                if (!identity.orgs.some((it: any) => it.orgId == this.currentUser.sessionId)) {
                    this.error(`Invalid Organization: ${this.currentUser.sessionId}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION,
                    )
                }

                let delQuery = `
                    delete from "IdentityRolewithOrg"
                    where org_id = ${this.currentUser.sessionId} and identity_id = '${id}'
                `

                let remaining = identity.orgs.filter((it: any) => it.orgId != this.currentUser.sessionId)
                if (remaining.length) {
                    let umeta = JSON.parse(JSON.stringify(
                        {
                            orgId: identity.default_org_id,
                            orgs: identity.orgs
                        }
                    ))
                    // let filtered = identity.orgs.filter((it: any) => it.orgId != this.currentUser.sessionId)
                    let newDefaultId = identity.default_org_id
                    let defaultOrgIdChanged = false
                    if (identity.default_org_id == this.currentUser.sessionId) {
                        if (remaining.length > 1) {
                            let orglist = remaining.map((it: any) => it.orgId)
                            let queryToselectDefaultOrg = `
                            
            select child_id as org_id,(
                WITH RECURSIVE OrgHierarchy AS (
                        SELECT org_id, parent_org_id
                        FROM public."Organization"
                        WHERE org_id=child_id and is_active=true
                        UNION ALL
                        SELECT o.org_id, o.parent_org_id
                        FROM public."Organization" o
                        INNER JOIN OrgHierarchy oh ON oh.parent_org_id = o.org_id
                    )
                    SELECT  array_agg(parent_org_id)  FROM OrgHierarchy where parent_org_id is not null

                ) as parents from unnest(Array[${orglist.join(',')}])AS data(child_id)
                            `
                            const sres = await this.userRepository.execute(queryToselectDefaultOrg)
                            if (sres.length) {
                                let isFound = false
                                orglist.map((it: number) => {
                                    if (!isFound) {
                                        if (sres.every((item: any) => item.org_id == it || item?.parents?.includes(it))) {
                                            isFound = true
                                            newDefaultId = it
                                        }
                                    }
                                })
                                if (!isFound) {
                                    Util.throwCustomError(403, ErrorMessage.IDENTITY_DELETE, ErrorCode.IDENTITY_DELETE)
                                    return
                                }
                            }

                        } else {
                            newDefaultId = remaining[0].orgId
                        }


                        defaultOrgIdChanged = true
                        await this.userRepository.execute(`update "Identity"
                        set org_id = ${newDefaultId}
                        where identity_id = '${id}'`)
                    }


                    await this.userRepository.execute(delQuery)


                    let orgChangedObj = {}
                    if (defaultOrgIdChanged) {
                        orgChangedObj = { defaultOrgId: newDefaultId }
                    }
                    this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                        identId,
                        [{
                            key: id,
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.DEL_ON_IDENTITY,
                                    data: {
                                        identityId: id,
                                        orgId: this.currentUser.sessionId,
                                        ...orgChangedObj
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
                                    category: KAFKA.CATEGORY.DEL_ON_SESSION,
                                    data: {
                                        identityId: id,
                                        orgId: this.currentUser.sessionId,
                                        ...orgChangedObj
                                    }
                                }
                            })
                        }])


                    if (delMFA) {
                        this.mgmtClientHandler.updateUser({ id: identity.auth0_identity_id, app_metadata: { use_mfa: false } }, { topMspId: identity.top_msp_id })
                    }
                } else {

                    var res1: MAPI = await this.mgmtClientHandler.deleteUser({ id: identity.auth0_identity_id }, { topMspId: identity.top_msp_id })
                    if (res1.error) {
                        this.error(`Error in deleting user from auth0: ${Util.stringifyError(res1.error)}`)
                        Util.throwAuth0Error(res1.error)
                    }
                    await Promise.all([
                         this.userRepository.execute(delQuery),
                         this.userRepository.updateById(id, { isActive: false }),
                     ]);

                    // Delete identity from Redis 
                    try {
                        this.info(`Deleting identity:${id} from Redis`);
                        await this.redisClientHandler.del(`identity:${id}`);
                        this.info(`Successfully deleted identity:${id} from Redis`);
                    } catch (redisErr) {
                        this.error(`Failed to delete identity: ${id} from Redis: `,redisErr);
                    }

                    // set all existing accepted toS as inactive
                    await this.userRepository.execute(
                        `UPDATE public.identity_tos_acceptance SET is_active = false WHERE identity_id = $1 AND is_active = true`,
                        [id]
                    );


                    this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                        identId,
                        [{
                            key: id,
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.DELETE_IDENTITY,
                                    data: {
                                        identityId: id,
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
                                    category: KAFKA.CATEGORY.REMOVE_SESSION,
                                    data: {
                                        identityId: id
                                    }
                                }
                            })
                        }])
                    this.identityProfile.deleteObject(`${process.env.IDENTITY_FOLDER}/image-${id}.png`)
                }
                this.userRepository.execute(`delete
                from "IdentitywithOrgVenue"
                    where identity_id = '${id}'`)
            } else {
                this.error(`Invalid Identity: ${id}`);
                Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
                return
            }


        } catch (e) {
            this.error(`Error:`,e)
            Util.throwInternalError(e)
        }
    }

    convertArrayToJSON = (arr: any) => {
        //this.info(`convertArrayToJSON: ${arr}, ${JSON.stringify(arr)}`)
        return arr.reduce((acc: any, val: any) => {
            let sval = val.split(':')
            if (sval.length == 2) {
                acc[sval[1]] = Math.max(acc[sval[1]] || 0, parseInt(sval[0]))
            }
            return acc
        }, {})
    }
}
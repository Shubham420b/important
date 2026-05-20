/***
 * 
 * Controller class for login
 * @file login.controller.ts
 * @description To get access-token.
 * @author Ajay Kumawat
 * @since 08 May 2023
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    post, put, get, del, response, Request, requestBody, RestBindings,
    param
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import { repository } from '@loopback/repository';
import { UserRepository } from '../../repositories';
import { OrgUtility } from '../../services';
import { Auth0Bindings, KafkaBindings, KafkaProducerHandler, ManagementClientHandler, UtilBindings, RoleCache, CacheBindings } from '../../components';


export class OIDCController extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @repository(UserRepository)
        public userRepository: UserRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(Auth0Bindings.MGMT_HANDLER)
        private mgmtClientHandler: ManagementClientHandler,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post('/enterprise/identity')
    async newIdentity(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'OIDCIdentityRequest',
                        type: 'object',
                        required: ['email', 'auth0UserId', 'connection'],
                        additionalProperties: false,
                        properties: {
                            email: { type: 'string', format: 'email' },
                            userName: { type: 'string' },
                            auth0UserId: { type: 'string' },
                            mappedAttribute: {
                                type: 'array',
                                items: { type: 'string' },
                            },
                            connection: {
                                type: 'object',
                                properties: {
                                    id: { type: 'string' },
                                    name: { type: 'string' },
                                    strategy: { type: 'string' },
                                }
                            }
                        }
                    }
                },
            },
        })
        user: any,
    ): Promise<any> {
        try {
            this.info(`saml-user:  ${JSON.stringify(user)}`);
            const { id } = user?.connection;
            if (!id) {
                this.error(`No Connection Id found for user`);
                return;
            }
            let enterprise: any = await this.userRepository.execute(`select enterprise.*, org_type_id, top_msp_id from enterprise 
                        join "Organization" org
                        on (org.org_id = enterprise.org_id and org.is_active = true)
                        where connection_id = '${id}' and enterprise.is_active = true`);
            enterprise = enterprise.length ? enterprise[0] : null;
            if (!enterprise || enterprise?.org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                this.error(`No Enterprise details found for ${id}`);
                return;
            }
            user.email = user?.email?.toLowerCase();
            let emailSpit = user?.email?.split("@");
            emailSpit = emailSpit.length ? emailSpit[emailSpit.length - 1] : null;
            if (!emailSpit || !enterprise.domains || !enterprise.domains.includes(emailSpit)) {
                this.error(`No Enterprise domains found for ${id}, domains: ${enterprise.domains}`);
                return;
            }

            // check if it already exists
            const _userexist = await this.userRepository.execute(`select * from "Identity" where auth0_identity_id = $1 and is_active = true`, [user.auth0UserId])
            if (_userexist.length > 0) {
                await this.mgmtClientHandler.updateUser({ id: user.auth0UserId, app_metadata: { createdAtShasta: true } }, { topMspId: enterprise.top_msp_id });
                await this.userRepository.updateById(_userexist[0].identity_id, { lastLogin: new Date() })
                return;
            }
            user.orgId = enterprise.org_id;
            user.topMspId = enterprise.top_msp_id;
            const defaultRole = [((await this.roleCache.getRolesByOrg(enterprise.org_type_id, {tag: 'read_only'}))?.[0] ?? {}).roleId];
            if (user?.mappedAttribute && user?.mappedAttribute?.length) {
                const _mapping = enterprise?.mapping || {};
                const _roles = new Set(user?.mappedAttribute.reduce((acc: any, group: string) => {
                    return acc.concat(_mapping[group] ?? []);
                }, []));
                if (_roles.size > 0) {
                    const systemRoles = await this.roleCache.getRolesByOrg(enterprise.org_type_id)
                    if (!systemRoles || !systemRoles.length) {
                        this.debug(`No roles found for org_type_id: ${enterprise.org_type_id}`)
                        return;
                    }
                    const sRoleIds = systemRoles.map((it: any) => it.roleId)
                    if (!Array.from(_roles).every((role: any) => sRoleIds.includes(role))) {
                        this.error(`Invalid role assigned to the user: ${Array.from(_roles)}`);
                        return;
                    }
                    const adminRoleIds = systemRoles.filter((it: any) => it.tags?.includes('admin')).map((it: any) => it.roleId);

                    user.editableRoles = false;
                    if(adminRoleIds.some((roleId: any) => _roles.has(roleId))){
                        user.roleIds = [adminRoleIds.find((roleId: any) => _roles.has(roleId))];
                    }else{
                        user.roleIds = Array.from(_roles);
                    }
                } else {
                    user.editableRoles = true;
                    user.roleIds = defaultRole;
                }
            } else {

                user.editableRoles = true;
                user.roleIds = defaultRole;
            }
            user.allVenues = true;
            user.lastLogin = new Date();
            let body: any = { ...Util._objectWithProperties(user, ['orgId', 'auth0UserId', 'email', 'userName', 'phone', 'lastLogin', 'editableRoles', 'topMspId']), token: Util.generatePassword({ special: false }) }


            let _newUser: any = await this.userRepository.create(body);
            let list = user.roleIds.map((it: any) => `(${it}, ${user.orgId}, '${_newUser.identityId}', ${user?.allVenues || false})`)
            let queryBridge = `
                insert into "IdentityRolewithOrg"(role_id,org_id, identity_id, all_venues)
                values
                ${list.join(',')}
                `
            try {
                await this.userRepository.execute(queryBridge)
                await this.mgmtClientHandler.updateUser({ id: user.auth0UserId, app_metadata: { createdAtShasta: true } }, { topMspId: enterprise.top_msp_id })

                // _newUser.role = user.roleName
                _newUser.orgId = user.orgId
                _newUser.roleIds = user.roleIds
                const identId = _newUser.identityId;
                this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                    identId,
                    [{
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
                await this.mgmtClientHandler.updateUser({ id: user.auth0UserId, app_metadata: { createdAtShasta: false } }, { topMspId: enterprise.top_msp_id })

                throw e
            }


        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post('/enterprise')
    async newOIDC(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'OIDCRequest',
                        type: 'object',
                        required: ['name', 'connectionId', 'strategy', 'orgId', 'domains'],
                        additionalProperties: false,
                        properties: {
                            name: { type: 'string' },
                            connectionId: { type: 'string' },
                            strategy: { type: 'string', default: 'oidc', enum: ['oidc', 'samlp'] },
                            orgId: { type: 'number', minimum: 1 },
                            domains: {
                                type: 'array',
                                items: {
                                    type: "string",
                                },
                                minItems: 1,
                            },
                            description: {
                                type: 'string',
                            },
                            mapping: {
                                type: 'object',
                                additionalProperties: true,
                            },

                        }
                    }
                },
            },
        })
        data: any,
    ): Promise<any> {
        try {
            this.info(`user:  ${JSON.stringify(data)}`);
            if (!data.domains?.every((it: string) => this.validateEmailDomain(it))) {
                Util.throwCustomError(422, 'Invalid domains received in the request', 'VALIDATION_FAILED' as any);
            }

            const _mapping = await this.constructGroup(data?.mapping || {});
            data.domains = data.domains.map((it: string) => it.toLowerCase());
            const domainsToString = data.domains.map((it: string) => `'${it}'`).join(',');
            const domainsAlreadyExist = await this.userRepository.execute(`select domains from enterprise where is_active = true and domains && Array[${domainsToString}]`)
            if (domainsAlreadyExist?.length) {
                this.error(`Recieved domains already exist in other enterprise connection`)
                Util.throwCustomError(422, 'Given domains already part of the other enterprise connection', 'VALIDATION_FAILED' as any);
            }
            const identityExistwithDomain = await this.userRepository.execute(`select email from "Identity" where email ilike any(array[ ${data.domains.map((it: string) => `'%@${it}'`).join(',')}])  and is_active = true`)
            if (identityExistwithDomain?.length) {
                this.error(`Recieved domains already exist in identity'ss email address`)
                Util.throwCustomError(422, 'Identity already exists with given domains', 'VALIDATION_FAILED' as any);
            }
            const orgExist = await this.userRepository.execute(`select org_id from "Organization" where org_id = ${data.orgId} and is_active = true and org_type_id in(1,2)`)
            if (!orgExist?.length) {
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            }
            const query = `INSERT INTO public.enterprise(
                name, connection_id, strategy, description, is_active, created_at, updated_at, org_id, domains, mapping)
                VALUES ('${data.name}', '${data.connectionId}', '${data.strategy}', ${data?.description ? `'${data?.description}'` : null}, true, to_timestamp(to_char(current_timestamp, 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM'), 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM'),to_timestamp(to_char(current_timestamp, 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM'), 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM'), ${data.orgId}, '{${data.domains.map((it: string) => `"${it}"`).join(',')}}','${JSON.stringify(_mapping)}'::jsonb)
                returning *`
            console.log(query);
            let res = await this.userRepository.execute(query);
            res = res?.length ? res[0] : null;
            if (res) {
                return {
                    enterpriseId: res.enterprise_id,
                    name: res.name,
                    connectionId: res.connection_id,
                    strategy: res.strategy,
                    orgId: res.org_id,
                    description: res.description,
                    domains: res.domains,
                    createdAt: res.created_at,
                    updatedAt: res.updated_at,
                    mapping: res.mapping,
                }
            }

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @put('/enterprise/{id}')
    async updateEnterprise(
        @param({
            name: 'id',
            in: 'path',
            description: 'enterpriseId',
            schema: { type: 'integer', maximum: 2147483647 },
        }) id: number,
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'OIDCRequestUpdate',
                        type: 'object',
                        additionalProperties: false,
                        properties: {

                            mapping: {
                                type: 'object',
                                additionalProperties: true,
                            },

                        }
                    }
                },
            },
        })
        data: any,
    ): Promise<any> {
        try {
            if (!data || !Object.keys(data).length) {
                this.error(`No body sent`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            this.info(`user:  ${JSON.stringify(data)}`);
            const _mapping = await this.constructGroup(data?.mapping || {});
            const enterprise = await this.userRepository.execute(`select * from enterprise where is_active = true and enterprise_id = ${id}`)
            if (!enterprise.length) {
                Util.throwCustomError(404, ErrorMessage.ENTERPRISE_NOT_FOUND, ErrorCode.ENTERPRISE_NOT_FOUND);
            }
            const query = `
            update enterprise
            set mapping = '${JSON.stringify(_mapping)}'::jsonb,
            updated_at = to_timestamp(to_char(current_timestamp, 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM'), 'YYYY-MM-DD HH24:MI:SS.MS+TZH:TZM')
            where enterprise_id = ${id}
             returning *`
            console.log(query);
            let res = await this.userRepository.execute(query);
            res = res?.rows?.length ? res?.rows?.[0] : null;

            if (res) {
                return {
                    enterpriseId: res.enterprise_id,
                    name: res.name,
                    connectionId: res.connection_id,
                    strategy: res.strategy,
                    orgId: res.org_id,
                    description: res.description,
                    domains: res.domains,
                    mapping: res.mapping,
                    createdAt: res.created_at,
                    updatedAt: res.updated_at
                }
            }

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/enterprise/{id}")
    @response(204, {
        description: "Enterprise DELETE success",
    })
    async getById(@param({
        name: 'id',
        in: 'path',
        description: 'enterpriseId',
        schema: { type: 'integer', maximum: 2147483647 },
    }) id: number): Promise<any> {
        try {
            const res = await this.userRepository.execute(`select enterprise_id as "enterpriseId", name, connection_id as "connectionId",strategy, org_id as "orgId", description,domains, mapping, created_at as "createdAt",updated_at as "updatedAt" from enterprise where enterprise_id = ${id}`)
            if (!res.length) {
                Util.throwCustomError(404, ErrorMessage.ENTERPRISE_NOT_FOUND, ErrorCode.ENTERPRISE_NOT_FOUND);
            }
            const org = await this.userRepository.execute(`select top_msp_id from "Organization" where org_id = ${res[0].orgId} and is_active = true`)
            if (org.length) {
                return await this.mgmtClientHandler.getConnection({ id: res[0].connectionId }, { topMspId: org[0].top_msp_id })
            }
            return res[0] ?? null;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get('/enterprise')
    async getOIDC(
    ): Promise<any> {
        try {

            return await this.userRepository.execute(`select enterprise_id as "enterpriseId", name, connection_id as "connectionId",strategy, org_id as "orgId", description,domains, mapping, created_at as "createdAt",updated_at as "updatedAt" from enterprise where is_active = true`)
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @del("/enterprise/{id}")
    @response(204, {
        description: "Enterprise DELETE success",
    })
    async deleteById(@param({
        name: 'id',
        in: 'path',
        description: 'enterpriseId',
        schema: { type: 'integer', maximum: 2147483647 },
    }) id: number): Promise<any> {
        try {
            const res = await this.userRepository.execute(`select * from enterprise where is_active = true and enterprise_id = ${id}`)
            if (!res.length) {
                Util.throwCustomError(404, ErrorMessage.ENTERPRISE_NOT_FOUND, ErrorCode.ENTERPRISE_NOT_FOUND);
            }
            const query = `select identity_id, auth0_identity_id, top_msp_id from "Identity" where email ilike any(array[ ${res[0].domains.map((it: string) => `'%@${it}'`).join(',')}]) and org_id = ${res[0].org_id} and is_active = true`
            const identity_list = await this.userRepository.execute(query);
            if (identity_list.length) {
                const identId = this.currentUser.identityId || 'system';
                await Promise.all([
                    this.mgmtClientHandler.deleteMultipleUsers(identity_list as any),
                    this.orgutil.deleteMultipleUsers(identity_list.map((it: any) => it.identity_id)),
                    this.userRepository.execute(`delete from "IdentityRolewithOrg" where identity_id in (${identity_list.map((it: any) => `'${it.identity_id}'`)})`),
                ])
                const deleteIdentityKafkaPayload = identity_list.map((it: any) => {
                    return {
                        
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.DELETE_IDENTITY,
                                    data: {
                                        identityId: it.identity_id,
                                    }
                                }
                            })
                    }
                })
                const deleteIdentitySessionKafkaPayload = identity_list.map((it: any) => {
                    return {
                        
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.REMOVE_SESSION,
                                    data: {
                                        identityId: it.identity_id,
                                    }
                                }
                            })
                    }
                })
                this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                    identId,deleteIdentityKafkaPayload
                    )

                this.producer.send(KAFKA.TOPIC.SESSION,
                    identId,
                    deleteIdentitySessionKafkaPayload)
            }
            await this.mgmtClientHandler.deleteConnection({ id: res[0].connection_id }, { topMspId: identity_list[0].top_msp_id }),

            await this.userRepository.execute(`update enterprise set is_active = false where is_active = true and enterprise_id = ${id}`);
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    validateEmailDomain = (domain: string) => {
        const regex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
        if (regex.test('test@' + domain)) {
            return true;
        }
        return false;
    }
    constructGroup = async (mapping: any = {}) => {
        const definedRoles = (await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID, {excludeFields:['role', 'orgTypeId', 'description', 'custom'] })).map(role => role.roleId);
        if (!Object.keys(mapping).length) {
            return {};
        }
        let valid_mapping: any = {};

        for (let group in mapping) {
            if (Array.isArray(mapping[group])) {
                if (mapping[group].length) {
                    if (this.isIntegerArray(mapping[group]) && mapping[group].every((it: number) => definedRoles.includes(it))) {
                        valid_mapping[group] = Array.from(new Set(mapping[group]));
                    } else {
                        Util.throwCustomError(422, 'Invalid mapping received in the request', 'VALIDATION_FAILED' as any)
                    }
                } else {
                    valid_mapping[group] = mapping[group];
                }
            }
        }
        return valid_mapping;
    }
    isIntegerArray = (value: any) => {
        var len;
        if (!Array.isArray(value)) {
            return false;
        }
        len = value.length;
        if (!len) {
            return false;
        }
        for (var i = 0; i < len; i++) {
            if (!(this.isNumber(value[i]) && value[i] % 1 === 0)) {
                return false;
            }
        }
        return true;
    }
    isNumber = (value: any) => {
        return (typeof value === 'number' || Object.prototype.toString.call(value) === '[object Number]') && value.valueOf() === value.valueOf();
    }
}

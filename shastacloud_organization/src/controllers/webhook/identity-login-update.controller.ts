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
    param,
    put,
    requestBody
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import { repository } from '@loopback/repository';
import { UserRepository } from '../../repositories';
import { Role, userIdPathProperty } from '../../models';
import { KafkaBindings, KafkaProducerHandler, RoleCache, CacheBindings } from '../../components';


export class IdentityLastLoginController extends BaseLogger {
    constructor(
        @repository(UserRepository)
        public userRepository: UserRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @put('/identity/{id}/sync-data')
    async updateUser(
        @param(userIdPathProperty) id: string,
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'IdentityRequestUpdate',
                        type: 'object',
                        additionalProperties: false,
                        properties: {
                            email: { type: 'string', format: 'email' },
                            userName: { type: 'string' },
                            mappedAttribute: {
                                type: 'array',
                                items: { type: 'string' },
                            },
                            connectionId: {
                                type: 'string',
                            }
                        }
                    }
                },
            },
        })
        user: any,
    ): Promise<any> {
        try {
            this.debug(`Updating user data for identity: ${id}, data: ${JSON.stringify(user)}`);
            if(!id){
                return;
            }
            if(id.includes('auth0|') || !user || !Object.keys(user).length){
                this.userRepository.updateAll({ lastLogin: new Date() }, { auth0UserId: id, isActive: true })
                return;
            }
            const query = `select "Identity".*, array_agg(role_id) as roles from "Identity"
                join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                on iro.identity_id = "Identity".identity_id
                where auth0_identity_id = '${id}' and is_active = true
            group by "Identity".identity_id, iro.org_id`
            let res = await this.userRepository.execute(query);
            if(!res.length){
                return;
            }
            this.info(`data: ${JSON.stringify(user)}`)
            res = res[0];
            let changes: any = {};
            let editableRoles = false;

            let payload: any = {lastLogin: new Date()}
            if(user.connectionId){
                let enterprise: any = await this.userRepository.execute(`select enterprise.*, org.org_type_id from enterprise
                    join "Organization" org
                        on (org.org_id = enterprise.org_id and org.is_active = true)
                    where connection_id = '${user.connectionId}' and enterprise.is_active = true`);
                if(!enterprise?.length){
                    this.debug(`Enterprise not found for connectionId: ${user.connectionId}`)
                    return;
                }
                const defaultRole = [((await this.roleCache.getRolesByOrg(enterprise[0].org_type_id, {tag: 'read_only'}))?.[0] ?? {}).roleId];
                if(Array.isArray(user?.mappedAttribute) && user?.mappedAttribute?.length){

                        if (user?.mappedAttribute) {
                            const _mapping = enterprise[0]?.mapping || {};
                            const _roles = new Set(user?.mappedAttribute.reduce((acc: any, group: string) => {
                                return acc.concat(_mapping[group] ?? []);
                            }, []));
                            if (_roles.size > 0) {

                                /**
                                 * Filter the mapped roles that are present in the system roles.
                                 * If the mapped role is an admin role, assign only that role to the user.
                                 * If no admin role is assigned, assign all the mapped roles to the user.
                                 */
                                const systemRoles = await this.roleCache.getRolesByOrg(enterprise[0].org_type_id)
                                if (!systemRoles || !systemRoles.length) {
                                    this.debug(`No roles found for org_type_id: ${enterprise[0].org_type_id}`)
                                    return
                                }
                                const sRoleIds = systemRoles.map((role: Role) => role.roleId)
                                if (!Array.from(_roles).every((roleId: any) => sRoleIds.includes(roleId))) {
                                    this.error(`Invalid role assigned to the user: ${Array.from(_roles)}`);
                                    return;
                                }
                                const adminRoleIds = systemRoles.filter((role: Role) => role.tags?.includes('admin')).map((role: Role) => role.roleId);
                                if(adminRoleIds.some((roleId: any) => _roles.has(roleId))){
                                    user.roleIds = [adminRoleIds.find((roleId: any) => _roles.has(roleId))];
                                }else{
                                    user.roleIds = Array.from(_roles);
                                }
                            } else {
                                editableRoles = true;
                                user.roleIds = defaultRole;
                            }
                        } else {
                            editableRoles = true;
                            user.roleIds = defaultRole;
                        }
                    
                }else{
                    editableRoles = true;
                    user.roleIds = defaultRole;
                }

                if((res.editable_roles && !editableRoles) || (!res.editable_roles)){
                    payload.editableRoles = editableRoles;
                    if(  !(user.roleIds.length === res.roles.length &&
                        res.roles.every((element: any, index: number) => user.roleIds.includes(element)))){
                            changes.roleIds = user.roleIds;
                        }
                }
                
            }
            
            if(res.name != user.userName){
                changes.userName = user.userName;
            }
            if(changes?.roleIds){

                let delQuery = `
                    delete from "IdentityRolewithOrg"  where identity_id = '${res.identity_id}'
                `
                let queryBridge = `
                    insert into "IdentityRolewithOrg"(role_id,org_id, identity_id, all_venues)
                    values
                    ${changes.roleIds.map((it: any) => `(${it}, ${res.org_id}, '${res.identity_id}', true)`).join(',')}
                    `
                await this.userRepository.execute(delQuery)
                await this.userRepository.execute(queryBridge)
                this.producer.send(KAFKA.TOPIC.SESSION,
                    res.identity_id,
                    [{value: JSON.stringify( {
                        id: res.identity_id,
                        message: {
                            category: KAFKA.CATEGORY.REMOVE_SESSION,
                            data: {
                                identityId: res.identity_id
                            }
                        }
                    })}])
            }
            if(changes.userName){
                payload.userName = changes.userName;
                this.producer.send(KAFKA.TOPIC.IDENTITY_TOPIC,
                    res.identity_id,
                    [{value: JSON.stringify( {
                        id: res.identity_id,
                        message: {
                            category: KAFKA.CATEGORY.UPDATE_IDENTITY,
                            data: {
                                identityId: id,
                                name: changes.userName,
                            }
                        }
                    })}])
            }
            await this.userRepository.updateAll(payload, { auth0UserId: id, isActive: true })
          } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }

    
}

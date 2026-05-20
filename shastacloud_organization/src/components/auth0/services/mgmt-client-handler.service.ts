import { BindingScope, ContextTags, inject, injectable } from "@loopback/core"
import { Auth0Bindings } from "../keys"
import {  Auth0RequestOptions, Auth0RequestPayload } from "../types"
import { ManagementClientInstances } from "./mgmt-client-instances.service"

/**
 * Handles the management client for interacting with Auth0's Management API.
 *
 * @class ManagementClientHandler
 * @constructor
 * @param {ManagementClient} management - Auth0's ManagementClient instance for making API requests.
 */
@injectable({ tags: { [ContextTags.KEY]: Auth0Bindings.MGMT_HANDLER }, scope: BindingScope.SINGLETON })
export class ManagementClientHandler {
    constructor(
        @inject(Auth0Bindings.MGMT_INSTANCES) private management: ManagementClientInstances) {
    }

    createUser(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).createUser({...payload, connection: 'Username-Password-Authentication'} as any, options);
    }
    updateUser(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).updateUser(payload, options);
    }
    getUser(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).getUser(payload, options);
    }
    getUserByEmail(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).getUserByEmail(payload, options);
    }
    async deleteMultipleUsers(idArray: {auth0_identity_id: string, top_msp_id: number}[]) {
        try {
            if (!idArray.length) {
                return { data: '', error: null }
            }

            let finalResult = await Promise.all(idArray.map((it) => this.deleteUser({id: it.auth0_identity_id}, {topMspId: it.top_msp_id})))
            const ret: MAPI = {
                data: finalResult,
                error: null
            };
            return ret;
        } catch (e) {
            const ret: MAPI = {
                data: null,
                error: e
            };
            return ret;
        }

    }
    unBlockUser(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).unBlockUser(payload,options);
    }
    deleteUser(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).deleteUser(payload,options);
    }
    deleteConnection(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
       return this.management.instance(options).deleteConnection(payload,options);  
    }
    getConnection(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).getConnection(payload,options)
    }
    getUserMFA(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).getUserMFA(payload,options);
    }
    deleteUserMFA(payload: Auth0RequestPayload, options: Auth0RequestOptions) {
        return this.management.instance(options).deleteUserMFA(payload,options);
    }
}
/***
 *
 * Export authentication
 * @file customAuth.ts
 * @description To authenticate custom token api.
 * @author Ajay Kumawat
 * @since 15 Feb 2023
 */

import {
    AuthenticationBindings,
    AuthenticationMetadata,
    AuthenticationStrategy
} from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    Request
} from "@loopback/rest";
import { UserProfile } from "@loopback/security";
import { BaseLogger } from "../logging";
import { APIClientBindings, APIHeaders, APIInfo } from "../components";
import { customAuthScope } from "./customScope";

export class CustomAuthenticationStrategy extends BaseLogger implements AuthenticationStrategy {
    name = "custom-auth";
    constructor(
        @inject(AuthenticationBindings.METADATA)
        private metadata: AuthenticationMetadata,
        @inject(APIClientBindings.API_INFO, { optional: true }) public apiInfo: APIInfo = {},
        @inject(APIClientBindings.HEADERS, { optional: true }) public headers: APIHeaders
    ) {
        super({identifier: 'CustomAuth', ...apiInfo})
    }

    async authenticate(request: Request): Promise<UserProfile | undefined> {
        
        const token = this.headers?.token!;
        if (!token){
            const err = {
                code: "credentials_required",
                message: "No authorization token was found",
                name: "UnauthorizedError",
                statusCode: 401,
            };
            throw err;
        }
        return new Promise<UserProfile | undefined>((resolve, reject) => {
            if (
                Array.isArray(this.metadata) &&
                this.metadata.length &&
                this.metadata[0].options &&
                this.metadata[0].options.scopes
            ) {
                const keyToken = this.metadata[0].options.scopes.filter((item: any) => customAuthScope[item] ? true : false)
                if (!keyToken.length) {
                    this.error(`${JSON.stringify(this.metadata[0].options.scopes)}`)
                    return reject({
                        statusCode: 403,
                        message: ErrorMessage.NOT_AUTHORIZED,
                        code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                    })
                } else {
                    if (!process.env[customAuthScope[keyToken[0]]]) {
                        this.error(`System token not found, tokenName: ${customAuthScope[keyToken[0]]}`)
                        return reject({ statusCode: 401, message: ErrorMessage.UNAUTHORIZED, code: ErrorCode.UNAUTHORIZED })
                    } else if (!token || token != process.env[customAuthScope[keyToken[0]]]) {
                        return reject({ statusCode: 401, message: ErrorMessage.UNAUTHORIZED, code: ErrorCode.UNAUTHORIZED })
                    }
                    resolve({...this.apiInfo, validateSession:(orgId:number) => CONSTANT.HIERARCHY.VALIDATED} as any);
                }
            } else {
                this.error(`No scope found`)
                reject({ statusCode: 401, message: ErrorMessage.UNAUTHORIZED, code: ErrorCode.UNAUTHORIZED })
            }

        });
    }
}

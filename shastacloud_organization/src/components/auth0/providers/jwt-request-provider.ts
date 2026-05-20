import {
    bind,
    BindingScope, config, ContextTags,
    inject,
    Provider
} from '@loopback/core';
import jwt, { RequestHandler } from 'express-jwt';
import { Auth0Tenant, JWTRequestHandler } from '../types';
import { Auth0Bindings } from '../keys';


const jwks = require('jwks-rsa');

@bind({ tags: { [ContextTags.KEY]: Auth0Bindings.JWT_REQUEST_HANDLER }, scope: BindingScope.SINGLETON })
export class JWTRequestProvider implements Provider<RequestHandler> {
    constructor(
        @config() private tenant: Auth0Tenant
    ) {

    }
    value() {
        return jwt({
            secret: jwks.expressJwtSecret({
                cache: true,
                rateLimit: true,
                jwksRequestsPerMinute: 5,
                jwksUri: `${this.tenant.issuer}.well-known/jwks.json`,
            }),
            audience: this.tenant.audience,
            issuer: this.tenant.issuer,
            algorithms: ['RS256'],
            // Customize `getToken` to allow `access_token` query string in addition
            // to `Authorization` header
            getToken: (req) => {
                if (
                    req.headers.authorization &&
                    req.headers.authorization.split(' ')[0] === 'Bearer'
                ) {
                    return req.headers.authorization.split(' ')[1];
                } else if (req.query && req.query.access_token) {
                    return req.query.access_token;
                }
                return null;
            },
        });

    }
}

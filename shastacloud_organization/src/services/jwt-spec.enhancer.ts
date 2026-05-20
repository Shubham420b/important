
import { bind } from '@loopback/core';
import {
    asSpecEnhancer,
    mergeOpenAPISpec,
    OASEnhancer,
    OpenApiSpec,
    ReferenceObject,
    SecuritySchemeObject
} from '@loopback/rest';
/***
 * 
 * Service class for Security in api
 * @file jwt-spec.enhancer.ts
 * @description Define security schema and extends for api.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
export type SecuritySchemeObjects = {
    [securityScheme: string]: SecuritySchemeObject | ReferenceObject;
};

export const SECURITY_SCHEME_SPEC: SecuritySchemeObjects = {
    BearerAuth: {
        type: 'http',
        scheme: 'bearer',
        bearerFormat: 'JWT',
        description: 'Authentication Token'
    },
    sessionId: {
        type: 'apiKey',
        in: 'header',
        name: 'session-id',
        description: 'Identifier for this organization'
    },
};

/**
 * A spec enhancer to add bearer token OpenAPI security entry to
 * `spec.component.securitySchemes`
 */
@bind(asSpecEnhancer)
export class SecuritySpecEnhancer implements OASEnhancer {
    name = 'bearerAuth';

    modifySpec(spec: OpenApiSpec): OpenApiSpec {
        const patchSpec = {
            components: {
                securitySchemes: SECURITY_SCHEME_SPEC,
            },
            security: [{
                "BearerAuth": [

                ],
                "sessionId": [

                ]
            }],
            paths: {
                "/identityDiscrepancies": undefined,
                "/orgDiscrepancies": undefined,
                "/permission": undefined,
                "/role/{id}/permission": undefined,
                "/organization/emailbounce": undefined
            }

        };
        const mergedSpec = mergeOpenAPISpec(spec, patchSpec);
        return mergedSpec;
    }
}

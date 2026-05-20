// GET /organization/{id}/tenant
// response {logo: <url>}

import { repository } from "@loopback/repository";
import { BaseLogger } from "../../logging";
import { UserRepository } from "../../repositories";
import { inject } from "@loopback/core";
import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { get, param } from "@loopback/rest";
import { Auth0Bindings, Auth0Tenant, CacheBindings, OrgCache } from "../../components";

export class TenantController extends BaseLogger {
    constructor(
        @repository(UserRepository) public userRepository: UserRepository,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) public currentUser: IdentityContext = {} as IdentityContext,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser });
    }


    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get('/organization/{id}/tenant', {
        responses: {
            '200': {
                description: 'Get tenant details by organization id',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                logo: { type: 'string' },
                            },
                        },
                    },
                },
            },
        },
        summary: 'Get tenant details by organization id',
        description: 'Fetches tenant details associated with the given organization id. Returns the logo URL of the tenant or a default logo if no tenant is found.',
    })
    async getTenantByOrgId(
        @param({
            name: 'id',
            in: 'path',
            required: true,
            description: 'Organization id',
            schema: { type: 'string' },
        })
        orgId: string,
    ): Promise<{ logo: string | null }> {
        this.info(`Fetching tenant details for organization id: ${orgId}`);


        // Get organization data to find topMspId
        const orgData = await this.orgCache.get(parseInt(orgId));
        if (!orgData) {
            this.error(`Organization ${orgId} not found or not active`);
            Util.throwCustomError(
                404,
                ErrorMessage.ORGANIZATION_NOT_FOUND,
                ErrorCode.ORGANIZATION_NOT_FOUND
            );
        }

        const topMspId = orgData.topMspId;
        this.debug(`Found topMspId ${topMspId} for orgId ${orgId}`);


        // finding the tenant by topmsp id of orgid
        const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == topMspId) || this.tenants.filter(tenant => tenant.isShasta)[0];

        // Get the logo from tenant's common image URL string or use default
        const logoFileName = `${tenant.commonImageUrlString}-banner.png`;
        const logoUrl = `https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${logoFileName}`;
        
        this.info(`Returning logo URL for organization id ${orgId}: ${logoUrl}`);
        return { logo: logoUrl };
    }

}
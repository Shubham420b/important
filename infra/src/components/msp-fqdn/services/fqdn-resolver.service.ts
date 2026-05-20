import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {MSPFQDNBindings} from '../keys';
import {BaseLogger} from '../../../logging';
import {FQDN_URL} from '../types';

// Define valid service types based on FQDN_URL interface
type ServiceType = keyof FQDN_URL;

/**
 * Service for resolving organization-specific URLs
 * Allows configuring different endpoints for different organizations
 * without exposing organization IDs in environment variable names
 */
@injectable({tags: {[ContextTags.KEY]: MSPFQDNBindings.FQDN_RESOLVER}, scope: BindingScope.SINGLETON})
export class FQDNResolver extends BaseLogger {
    constructor(
        @inject(MSPFQDNBindings.FQDN) private fqdn: FQDN_URL[],
    ) {
        super({method: 'urlResolver', identifier: 'fqdn-resolver'});
    }

    /**
     * Resolves a URL for a specific organization and service type
     *
     * @param serviceType - Type of service (e.g., 'RTTY_URL', 'CERT_URL', 'rootOrg', 'isShasta')
     * @param orgId - Organization ID
     * @returns The resolved URL or value
     */
    resolveUrl(serviceType: ServiceType, orgId?: number): any {


        if (!orgId) {
            this.debug(`No orgId provided, using default value for ${serviceType}`);
            return this.getDefaultServiceUrl(serviceType);
        }

        const mspFQDN = this.fqdn.find((it: FQDN_URL) => it.rootOrg.orgId == orgId);

        if(mspFQDN){
            this.debug(`using FQDN ${orgId} value for ${serviceType}`);
            return mspFQDN[serviceType];
        }else{
            // No matching ORG_ID found or no corresponding URL, use default value
            this.debug(`Using default ${serviceType} value for orgId ${orgId}`);
            return this.getDefaultServiceUrl(serviceType);
        }

    }

    /**
     * Gets the default value for a service type
     *
     * @param serviceType - Type of service (e.g., 'RTTY_URL', 'CERT_URL', 'rootOrg', 'isShasta')
     * @returns The default value for the service type
     */
    private getDefaultServiceUrl(serviceType: ServiceType): any {
        const defaultFQDN: FQDN_URL = this.fqdn.filter(tenant => tenant.isShasta)[0];
        return defaultFQDN[serviceType];
    }
}


import {MSPFQDNBindings} from "./keys"
import {FQDN_URL} from "./types";

export const ConfigMap = {
    [MSPFQDNBindings.FQDN.key]: (options?: {}): FQDN_URL[] => {
        const _env = process.env;
        let result = {} as any;

        // Group environment variables by their suffix (VELOCITY, SHASTA, etc.)
        for(let [field, value] of Object.entries(_env)){
            if (field.startsWith('FQDN_')) {
                // Strip off 'FQDN_' prefix
                const rest = field.substring(5); // e.g., SHASTA_RTTY_URL
                const underscoreIndex = rest.indexOf('_');

                if (underscoreIndex !== -1) {
                    const tenant = rest.substring(0, underscoreIndex); // e.g., SHASTA
                    const key = rest.substring(underscoreIndex + 1);   // e.g., RTTY_URL

                    result[tenant] = {
                        ...result[tenant],
                        [key]: value
                    };
                }
            }
        }


        // Convert result objects to the expected format
        const tenants = Object.values(result).reduce((acc: FQDN_URL[], tenant:any) => {

            acc.push({
                RTTY_URL: tenant.RTTY_URL,
                CERT_URL: tenant.CERT_URL,
                RTTY_PORT: tenant.RTTY_PORT,
                rootOrg: {
                    orgId: parseInt(tenant.ROOT_ORG_ID),
                    orgTypeId: parseInt(tenant.ROOT_ORG_TYPE_ID),
                },
                isShasta: parseInt(tenant.ROOT_ORG_TYPE_ID) === 1
            });
            return acc;
        }, []);

        return [...tenants.filter(tenant => tenant.isShasta), ...tenants.filter(tenant => !tenant.isShasta)]
    }
}

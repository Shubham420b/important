import { Auth0Bindings } from "./keys";
import { Auth0Tenant } from "./types";

export const ConfigMap = {

    [Auth0Bindings.TENANTS.key]: ():Auth0Tenant[] => {

        const _env = process.env;
        let result = {} as any;
        for(let [field, value] of Object.entries(_env)){
            if(field.startsWith('AUTH0_TENANT_')){
                const midPlusSuffix = field.substring(13);
                const suffixIndex = midPlusSuffix.indexOf('_');
                const tenantName = field.substring(13, 13 + suffixIndex)
                const key = field.substring(14 + suffixIndex)
                result[tenantName] = {...result[tenantName], [key] : value}
            }
        }
        const tenants = Object.values(result).reduce((acc: Auth0Tenant[], tenant: any) => {
            acc.push({
                audience: tenant.AUDIENCE,
                domain: tenant.DOMAIN,
                issuer: tenant.ISSUER,
                connection: tenant.CONNECTION,
                connectionId: tenant.CONNECTION_ID,
                mgmtClientId: tenant.MGMT_CLIENT_ID,
                mgmtClientSecret: tenant.MGMT_CLIENT_SECRET,
                rootOrg: {
                    orgId: parseInt(tenant.ROOT_ORG_ID),
                    orgName: tenant.ROOT_ORG.trim(),
                    orgTypeId: parseInt(tenant.ROOT_ORG_TYPE_ID),
                },
                webHost: tenant.WEB_HOST,
                sourceEmail: tenant.SOURCE_EMAIL,
                supportEmail: tenant.SUPPORT_EMAIL,
                salesEmail: tenant.SALES_EMAIL,
                quoteBccEmail: tenant.QUOTE_BCC_EMAIL,
                commonText: tenant.COMMON_TEXT,
                commonImageUrlString: tenant.COMMON_IMAGE_URL_STRING,
                isShasta: parseInt(tenant.ROOT_ORG_TYPE_ID) == 1
            })
            return acc;
        },[])
        //console.log(tenants)
        return [...tenants.filter(tenant => tenant.isShasta), ...tenants.filter(tenant => !tenant.isShasta)]
    }
}

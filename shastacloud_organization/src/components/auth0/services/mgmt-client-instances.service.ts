import { BindingScope, ContextTags, inject, injectable } from "@loopback/core"
import { Auth0Bindings } from "../keys"
import { Auth0RequestOptions, Auth0Tenant } from "../types"
import { ManagmentAPI } from "./mgmt-api.service"
import { APIBaseClient, APIClientBindings } from "../../api-client"
import { RetryUtil, TokenHandler } from "../../util/sevices"
import { UtilBindings } from "../../util"


@injectable({ tags: { [ContextTags.KEY]: Auth0Bindings.MGMT_INSTANCES }, scope: BindingScope.SINGLETON })
export class ManagementClientInstances {
    
    private auth0Mgmts: {[topMspId: string]: ManagmentAPI}
    private shastaId: number;

    constructor(@inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
    @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
    @inject(APIClientBindings.BASE_CLIENT) private apiBaseClient: APIBaseClient,
    ) {
        this.shastaId = tenants.filter(tenant => tenant.isShasta)[0].rootOrg.orgId;
        this.createInstances(retryUtil, apiBaseClient);
    }
    private createInstances(retryUtil: RetryUtil, apiBaseClient: APIBaseClient) {
        this.auth0Mgmts = this.tenants.reduce((acc: any, tenant:Auth0Tenant) => {
            acc[tenant.rootOrg.orgId] = new ManagmentAPI(tenant,apiBaseClient, new TokenHandler(retryUtil, apiBaseClient));
            return acc;
        },{});
    }
    instance = (options?: Auth0RequestOptions):ManagmentAPI =>  {
        return this.auth0Mgmts[options?.topMspId!] || this.auth0Mgmts[this.shastaId];
    }
}
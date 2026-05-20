import { BindingScope, ContextTags, inject, injectable } from "@loopback/core"
import { Auth0Bindings } from "../keys"
import { Auth0Tenant } from "../types"
import { RequestHandler } from "express-jwt"
import { JWTRequestProvider } from "../providers"


@injectable({ tags: { [ContextTags.KEY]: Auth0Bindings.JWT_INSTANCES }, scope: BindingScope.SINGLETON })
export class JWTRequestInstances {

    private jwtReqs: { [issuer: string]: RequestHandler }
    private shastaIssuer: string;

    constructor(@inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
    ) {
        this.shastaIssuer = tenants.filter(tenant => tenant.isShasta)[0].issuer;
        this.createInstances();
    }
    /**
     * Create a map of tenant issuers to JWT request handlers.
     *
     * This method creates a map of tenant issuers to JWT request handlers.
     * The map is used by the {@link JWTRequestInstances.instance} method
     * to return the JWT request handler for a given issuer.
     */
    private createInstances() {
        this.jwtReqs = this.tenants.reduce((acc: any, tenant: Auth0Tenant) => {
            acc[tenant.issuer] = new JWTRequestProvider(tenant).value();
            return acc;
        }, {});
    }
    /**
     * Get the JWT request handler for a given issuer.
     *
     * If the issuer is undefined, the JWT request handler for the Shasta tenant is returned.
     * @param issuer - The issuer for which to get the JWT request handler.
     * @returns The JWT request handler for the given issuer.
     */
    instance = (issuer?: string): RequestHandler => {
        return this.jwtReqs[issuer!] || this.jwtReqs[this.shastaIssuer];
    }
}
/***
 *
 * Service class for Session maintain
 * @file hierarchysession.ts
 * @description Define HierarchySession for Organization.
 * @author Parth Patel
 * @since 17 June 2023
 */

import { BindingScope, injectable } from "@loopback/core";


let session: { [attribute: number]: number } = {}
@injectable({ scope: BindingScope.TRANSIENT })
export class OrgTypeSession {
    constructor() {
    }

    get(orgId: number): number {
        if (!orgId) {
            return 0
        }
        return session[orgId] || 0;
    }
    set(orgId: number, orgTypeId: number): void {
        if (!orgId || !orgTypeId) {
            return;
        }
        session[orgId] = orgTypeId;
    }
    del(orgId: number): void {
        if (!orgId) {
            return;
        }
        delete session[orgId];
    }

}

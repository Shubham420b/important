/***
 * 
 * Service class for Session maintain
 * @file hierarchysession.ts
 * @description Define HierarchySession for Organization.
 * @author Ajay Kumawat
 * @since 17 June 2023
 */

import { BindingScope, injectable } from "@loopback/core";


let session: { [attribute: number]: number[] } = {}
@injectable({ scope: BindingScope.TRANSIENT })
export class HierarchySession {
    constructor() {
    }

    get(parent: number, child: number): boolean {
        if (!parent || !child) {
            return false
        }
        const item: number[] = session[parent] || [];
        return item.includes(child)
    }
    set(parent: number, child: number): void {
        if (!parent || !child) {
            return;
        }
        let item: number[] = session[parent] || [];
        item.push(child)
        session[parent] = item;
    }
    del(child: number): void {
        if (!child) {
            return;
        }
        Object.keys(session)
            .map((parent: string) => {
                let item: number[] = session[parent as any] || []
                const index = item.indexOf(child);
                if (index > -1) {
                    item.splice(index, 1);
                    session[parent as any] = item;
                }
            })
    }

}

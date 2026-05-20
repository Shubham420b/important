import { TipBindings } from "./keys"
import { Creds, TipRoute } from "./types";

export const ConfigMap = {
    [TipBindings.CREDS.key]: (options?: {}):Creds => {
        return {
            "userId": process.env.TIP_USERID!,
            "password": process.env.TIP_PASSWORD!
        };
    },   
    [TipBindings.ROUTE.key]: (options?: {}): TipRoute => {
        return {
            AUTH: process.env.TIP_AUTH_URL || '',
            ENTITY: process.env.TIP_PROV_URL + '/entity',
            VENUE: process.env.TIP_PROV_URL + '/venue'
        }
    }
}

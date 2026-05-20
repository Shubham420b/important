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
            DEVICE: process.env.TIP_GATEWAY_URL + "/device",
            FILE: process.env.TIP_GATEWAY_URL + "/file"
        }
    }
}

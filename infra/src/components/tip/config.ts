import {TipBindings} from "./keys"
import {Creds, TipRoute} from "./types";

export const ConfigMap = {
    [TipBindings.CREDS.key]: (options?: {}): Creds => {
        return {
            "userId": process.env.TIP_USERID!,
            "password": process.env.TIP_PASSWORD!
        };
    },
    [TipBindings.CERTCREDS.key]: (options?: {}): Creds => {
        return {
            "userId": process.env.TIP_CERT_USERID!,
            "password": process.env.TIP_CERT_PASSWORD!
        };
    },
    [TipBindings.ROUTE.key]: (options?: {}): TipRoute => {
        return {
            INVENTORY: process.env.TIP_PROV_URL + "/inventory",
            VENUE: process.env.TIP_PROV_URL + "/venue",
            DEVICE: process.env.TIP_GATEWAY_URL + "/device",
            ENTITY: process.env.TIP_PROV_URL + "/entity",
            CERTIFICATE: process.env.TIP_CERT_URL + "/certificate",
            TRANSFER: process.env.TIP_CERT_URL + "/transfer",
            AUTH: process.env.TIP_AUTH_URL || '',
            DEVICEMODEL: process.env.TIP_FMS_URL + "/deviceModel",
            CERTAUTH: process.env.TIP_CERT_URL + "/oauth2",
            GATEWAY: process.env.TIP_GATEWAY_URL || '',
        }
    }
}

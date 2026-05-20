import { EmailBindings } from "./keys"

export const ConfigMap = {
    [EmailBindings.CONFIG.key]: (options?: {}) => {
        return {
            sesConfigSet: process.env.SES_CONFIG_SET,
            ...options,
        }
    },
}

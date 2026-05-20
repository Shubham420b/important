import { AWSBindings } from "./keys"

export const ConfigMap = {
    [AWSBindings.CONFIG.key]: (options?: {}) => {
        return {
            region: process.env.REGION,
            ...options
        }
    }
}

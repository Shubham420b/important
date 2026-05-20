import { RedisBindings } from "./keys";
import { RedisOptions } from "./types";

export const ConfigMap = {
     [RedisBindings.REDIS_ENABLED.key]: (options?: {}):boolean => {
            return process.env?.REDIS_ENABLED != 'false';
    },
    [RedisBindings.CONFIG.key]: (options?: {}):RedisOptions => {
        const tlsConfig = process.env.CACHE_TYPE == 'aws_elasticache' ? {socket: {tls:true}} : {}
        return {
            url: process.env.REDIS_URL!,
            ...tlsConfig
        }
    },
    
}

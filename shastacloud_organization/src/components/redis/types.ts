import { RedisClientType } from "redis";

export type RedisClient = RedisClientType

export interface RedisOptions {
    url: string,
    socket?: {
        tls: boolean
    }
}

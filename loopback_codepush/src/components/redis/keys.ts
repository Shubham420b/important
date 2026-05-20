import { BindingKey } from "@loopback/core";
import { RedisComponent } from "./redis.component";
import {RedisClient, RedisOptions} from './types';
import { RedisClientHandler } from "./services";
import { RedisObserver } from "./observers/redis.observer";
export namespace RedisBindings{
    export const COMPONENT = BindingKey.create<RedisComponent>('components.RedisComponent');
    export const REDIS = BindingKey.create<RedisClient>('redis')
    export const CONFIG = BindingKey.create<RedisOptions>('redis.config')
    export const REDIS_ENABLED = BindingKey.create<boolean>('redis.client.Enabled')
    export const CLIENT_HANDLER = BindingKey.create<RedisClientHandler>('redis.RedisClientHandler')
    export const OBSERVER = BindingKey.create<RedisObserver>('redis.observer')
}
import { Binding, BindingScope, Component, Constructor, ContextTags, injectable, LifeCycleObserver, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { RedisBindings } from "./keys";
import { ConfigMap } from "./config";
import { RedisClientProvider } from "./providers";
import { RedisClientHandler } from "./services";
import { RedisObserver } from "./observers";

@injectable({tags: {[ContextTags.KEY]: RedisBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class RedisComponent implements Component {
    providers: ProviderMap = {
        [RedisBindings.REDIS.key]:RedisClientProvider
    };

    services: ServiceOrProviderClass[] = [
        RedisClientHandler
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    lifeCycleObservers?: Constructor<LifeCycleObserver>[] =  [RedisObserver];
}
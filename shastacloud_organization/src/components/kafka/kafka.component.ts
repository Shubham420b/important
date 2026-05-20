import { Binding, BindingScope, Component, Constructor, ContextTags, injectable, LifeCycleObserver, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { KafkaBindings } from "./keys";
import { KafkaAdminProvider, KafkaProducerProvider, KafkaProvider } from "./providers";
import { KafkaAdminHandler, KafkaProducerHandler } from "./services";
import {  ConfigMap } from "./config";
import { KafkaConsumerObserver } from "./observers";

@injectable({tags: {[ContextTags.KEY]: KafkaBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class KafkaComponent implements Component{
    providers: any = {
        [KafkaBindings.KAFKA.key]: KafkaProvider,
        [KafkaBindings.PRODUCER.key]: KafkaProducerProvider,
        [KafkaBindings.ADMIN.key]: KafkaAdminProvider,
    }

    services: ServiceOrProviderClass[] = [
        KafkaProducerHandler,
        KafkaAdminHandler,
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    lifeCycleObservers?: Constructor<LifeCycleObserver>[] =  [KafkaConsumerObserver];
    
}
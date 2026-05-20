import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { MSPFQDNBindings } from "./keys";
import { ConfigMap } from "./config";
import { FQDNResolver } from './services';

@injectable({tags: {[ContextTags.KEY]: MSPFQDNBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class MSPFQDNComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        FQDNResolver
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));

}

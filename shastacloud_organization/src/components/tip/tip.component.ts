import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { TipBindings } from "./keys";
import { TipRestAPI } from "./services";
import { ConfigMap } from "./config";


@injectable({tags: {[ContextTags.KEY]: TipBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class TipComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        TipRestAPI,
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    
}
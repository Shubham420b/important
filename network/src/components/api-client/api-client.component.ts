import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { APIClientBindings } from "./keys";
import { APIBaseClient, APIClient, APIClientReq } from "./services";
import { ConfigMap } from "./config";


@injectable({tags: {[ContextTags.KEY]: APIClientBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class APIClientComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        APIClient,
        APIBaseClient,
        APIClientReq
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
}

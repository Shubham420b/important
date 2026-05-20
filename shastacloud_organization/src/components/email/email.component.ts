import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { EmailBindings } from "./keys";
import { ConfigMap } from "./config";
import { EmailHandler } from "./services";

@injectable({tags: {[ContextTags.KEY]: EmailBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class EmailComponent implements Component {
    providers: ProviderMap = {
    };

    services: ServiceOrProviderClass[] = [
        EmailHandler
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key: string) => Binding.bind(key).to(ConfigMap[key]()));
}
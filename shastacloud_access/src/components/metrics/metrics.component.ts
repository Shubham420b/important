import { BindingScope, Component, ContextTags, injectable, ProviderMap } from "@loopback/core";
import { MetricsBindings } from "./keys";
import { RegistryProvider } from "./providers/registry.provider";


@injectable({tags: {[ContextTags.KEY]: MetricsBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class MetricsComponent implements Component {
    providers: ProviderMap = {
        [MetricsBindings.REGISTRY.key]: RegistryProvider
    };
}
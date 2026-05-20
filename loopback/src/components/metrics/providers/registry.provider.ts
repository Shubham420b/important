import { ApplicationMetadata, bind, BindingScope, ContextTags, CoreBindings, inject, Provider } from "@loopback/core";
import { Registry } from "prom-client";
import { MetricsBindings } from "../keys";


@bind({
    tags: { [ContextTags.KEY]: MetricsBindings.REGISTRY },
    scope: BindingScope.SINGLETON,
})
export class RegistryProvider implements Provider<Registry> {
    constructor(  @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    ) {
    }

    value(): Registry {
        const registry = new Registry();
        registry.setDefaultLabels({app: this.appMetadata.name+ '-' + process.env.NODE_ENV})
        return registry;
    }
}   
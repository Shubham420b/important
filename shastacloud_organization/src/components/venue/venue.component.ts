import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { VenueBindings } from "./keys";
import { VenueHandler } from "./services";

@injectable({tags: {[ContextTags.KEY]: VenueBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class VenueComponent implements Component {
    providers: ProviderMap = {};
    services: ServiceOrProviderClass[] = [
        VenueHandler
    ];    
}
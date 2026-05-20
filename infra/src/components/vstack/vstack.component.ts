import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { vStackBindings } from "./keys";
import {vStackService} from './services';

@injectable({tags: {[ContextTags.KEY]: vStackBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class vStackComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        vStackService
    ];

}

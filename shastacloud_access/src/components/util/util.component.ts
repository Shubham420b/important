import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { UtilBindings } from "./keys";
import { RetryUtil, TokenHandler } from "./sevices";


@injectable({tags: {[ContextTags.KEY]: UtilBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class UtilComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        RetryUtil,
        TokenHandler,
    ];

}

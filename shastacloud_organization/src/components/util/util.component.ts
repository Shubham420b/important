import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { UtilBindings } from "./keys";
import { CipherHandler, GoogleAPIHandler, IdentityAccessUtil, RetryUtil } from "./sevices";
import { ConfigMap } from "./config";
import { TokenHandler } from "./sevices/token-handler.service";


@injectable({tags: {[ContextTags.KEY]: UtilBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class UtilComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        CipherHandler,
        IdentityAccessUtil,
        GoogleAPIHandler,
        RetryUtil,
        TokenHandler
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    
}
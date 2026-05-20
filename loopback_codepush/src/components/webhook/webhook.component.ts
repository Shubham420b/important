import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { WebhookBindings } from "./keys";
import { WebhookHandler } from "./services/webhook-handler.service";
import { WebhookManager } from "./services/webhook-manager.service";


@injectable({tags: {[ContextTags.KEY]: WebhookBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class WebhookComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        WebhookHandler,
        WebhookManager
    ];
    
}
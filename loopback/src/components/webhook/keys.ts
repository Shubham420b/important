import { BindingKey } from "@loopback/core";
import { WebhookComponent } from "./webhook.component";
import { WebhookHandler } from "./services/webhook-handler.service";
import { WebhookManager } from "./services/webhook-manager.service";

export namespace WebhookBindings {
    export const COMPONENT = BindingKey.create<WebhookComponent>('components.WebhookComponent');
    export const WEBHOOK_HANDLER = BindingKey.create<WebhookHandler>('services.WebhookHandler');
    export const WEBHOOK_MANAGER = BindingKey.create<WebhookManager>('services.WebhookManager');
}

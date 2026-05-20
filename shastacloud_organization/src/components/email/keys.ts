import { BindingKey } from "@loopback/core";
import { EmailComponent } from "./email.component";
import { EmailHandler } from "./services";
import { EmailConfig } from "./types";
export namespace EmailBindings{
    export const COMPONENT = BindingKey.create<EmailComponent>('components.EmailComponent');
    export const HANDLER = BindingKey.create<EmailHandler>('email.handler');
    export const CONFIG = BindingKey.create<EmailConfig>('email-config');
}
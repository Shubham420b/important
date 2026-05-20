import { BindingKey } from "@loopback/core";
import { TipComponent } from "./tip.component";
import { TipRestAPI } from "./services";
import { Creds, TipRoute } from "./types";

export namespace TipBindings {
    export const COMPONENT = BindingKey.create<TipComponent>('components.TipComponent');
    export const REST_API = BindingKey.create<TipRestAPI>('tip.TipRestAPI');
    export const CREDS = BindingKey.create<Creds>('tip.creds')
    export const ROUTE = BindingKey.create<TipRoute>('tip.route')
    export const CERTCREDS = BindingKey.create<Creds>('tip.certcreds')
}

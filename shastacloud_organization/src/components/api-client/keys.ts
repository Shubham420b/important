import { BindingKey } from "@loopback/core";
import { APIClient } from "./services/api-client.service";
import { APIClientComponent } from "./api-client.component";
import { APIHeaders, APIInfo } from "./types";
import { APIBaseClient, APIClientReq } from "./services";

export namespace APIClientBindings {
    export const COMPONENT = BindingKey.create<APIClientComponent>('components.APIClientComponent');
    export const BASE_CLIENT = BindingKey.create<APIBaseClient>('apiclient.base.client');
    export const CLIENT = BindingKey.create<APIClient>('apiclient.client');
    export const CLIENT_REQ = BindingKey.create<APIClientReq>('apiclient.client.request');
    export const TOKEN = BindingKey.create<string>('apiclient.token');
    export const HEADERS = BindingKey.create<APIHeaders>('apiclient.headers');
    export const API_INFO = BindingKey.create<APIInfo>('apiclient.api-info');
}

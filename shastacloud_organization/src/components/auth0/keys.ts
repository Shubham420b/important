import { BindingKey } from "@loopback/core";
import { Auth0Component } from "./auth0.component";
import { ManagementClientHandler, ManagementClientInstances, JWTRequestInstances, ManagmentAPI } from "./services";
import { Auth0Tenant, JWTRequestHandler } from "./types";

export namespace Auth0Bindings {
    export const COMPONENT = BindingKey.create<Auth0Component>('components.Auth0Component');
    export const MGMT_HANDLER = BindingKey.create<ManagementClientHandler>('auth0.ManagementClientHandler');
    export const MGMT_INSTANCES = BindingKey.create<ManagementClientInstances>('auth0.ManagementClientInstances');

    export const TENANTS = BindingKey.create<Auth0Tenant[]>('tenants');
    export const JWT_REQUEST_HANDLER = BindingKey.create<JWTRequestHandler>('auth0.JWTRequestHandler',);
    export const JWT_INSTANCES = BindingKey.create<JWTRequestInstances>('auth0.JWTRequestInstances');

    export const MGMT_API = BindingKey.create<ManagmentAPI>('auth0.ManagmentAPI');

}

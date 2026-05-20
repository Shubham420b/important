import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { Auth0Bindings } from "./keys";
import { JWTRequestProvider } from "./providers";
import {JWTRequestInstances, ManagementClientInstances, ManagementClientHandler } from "./services";
import { ConfigMap } from "./config";

/**
 * Represents the Auth0 component for LoopBack application.
 * This component provides services and providers for interacting with Auth0 Management API.
 *
 * @class Auth0Component
 * @implements {Component}
 */
@injectable({tags: {[ContextTags.KEY]: Auth0Bindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class Auth0Component implements Component {
    /**
     * A map of providers for the Auth0 component.
     * The key is the binding key for the provider, and the value is the provider class.
     *
     * @property {ProviderMap} providers
     * @memberof Auth0Component
     */
    providers: ProviderMap = {
        [Auth0Bindings.JWT_REQUEST_HANDLER.key]: JWTRequestProvider,
    };

    /**
     * An array of services provided by the Auth0 component.
     * Each service is a class that implements the `ServiceOrProviderClass` interface.
     *
     * @property {ServiceOrProviderClass[]} services
     * @memberof Auth0Component
     */
    services: ServiceOrProviderClass[] = [
        ManagementClientInstances,
        JWTRequestInstances,
        ManagementClientHandler,
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    
}
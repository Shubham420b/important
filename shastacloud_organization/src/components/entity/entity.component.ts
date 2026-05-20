import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { EntityBindings } from "./keys";
import { EntityHandler } from "./services";


@injectable({tags: {[ContextTags.KEY]: EntityBindings.COMPONENT}, scope: BindingScope.SINGLETON})

/**
 * A component that manages services and providers related to entities.
 *
 * @class EntityComponent
 * @implements {Component}
 */
export class EntityComponent implements Component {

    /**
     * An array of service or provider classes for the Entity component.
     * These services or providers will be injected into the application when the EntityComponent is bound.
     *
     * @type {ServiceOrProviderClass[]}
     * @memberof EntityComponent
     */
    services: ServiceOrProviderClass[] = [
        EntityHandler
    ];

}
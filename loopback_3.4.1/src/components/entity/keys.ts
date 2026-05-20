import { BindingKey } from "@loopback/core";
import { EntityComponent } from "./entity.component";
import { EntityHandler } from "./services";

/**
 * This namespace contains constants representing binding keys for various Entity-related components.
 */

export namespace EntityBindings {
    /**
     * This function creates a binding key for the EntityComponent.
     * It is used to bind the EntityComponent to the application's dependency injection container.
     *
     * @remarks
     * The binding key is used to retrieve the EntityComponent instance from the container.
     *
     * @returns A binding key representing the EntityComponent.
     *
     */
    export const COMPONENT = BindingKey.create<EntityComponent>('components.EntityComponent');
    
    /**
     * This function creates a binding key for the EntityHandler.
     * It is used to bind the EntityHandler to the application's dependency injection container.
     *
     * @remarks
     * The binding key is used to retrieve the EntityHandler instance from the container.
     *
     * @param key - A string representing the unique identifier for the binding key.
     *              It is recommended to use a dot-separated string to represent the hierarchy of components.
     *              In this case, 'components.EntityHandler' is used.
     *
     * @returns A binding key representing the EntityHandler.
     *          This binding key can be used to inject the EntityHandler instance into other parts of the application.
     *
     */
    export const ENTITY_HANDLER = BindingKey.create<EntityHandler>('components.EntityHandler');


}

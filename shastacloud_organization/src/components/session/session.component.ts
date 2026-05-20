import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { SessionBindings } from "./keys";
import { DynamicSessionMapProvider } from "./providers";
import { SessionManager } from "./services";

/**
 * A component for managing session-related functionality in a LoopBack application.
 *
 * @remarks
 * This component provides services and providers for managing dynamic session maps
 * and session management.
 *
 */
@injectable({tags: {[ContextTags.KEY]: SessionBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class SessionComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        DynamicSessionMapProvider,
        SessionManager
    ];
}
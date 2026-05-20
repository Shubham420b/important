import { bind, BindingScope, ContextTags } from "@loopback/core";
import { ProviderBindings } from "../keys";

/**
 * A provider for a dynamic socket map. This class is bound to the application context
 * using the `ProviderBindings.SOCKET_MAP` key and is a singleton scope.
 *
 * @class DynamicSocketMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: ProviderBindings.SOCKET_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicSocketMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic socket map.
     *
     * @static
     * @returns {SocketMap} A new instance of a `Map`.
     * @memberof DynamicSocketMapProvider
     */
    static value(): SocketMap {
        return new Map();
    }
}
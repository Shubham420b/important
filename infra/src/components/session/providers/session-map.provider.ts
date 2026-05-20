import { bind, BindingScope, ContextTags } from "@loopback/core";
import { SessionBindings } from "../keys";
import { SessionMap } from "../types";

/**
 * A provider for a dynamic session map. This class is bound to the application context
 * using the `SessionBindings.SESSION_MAP` key and is a singleton scope.
 *
 * @class DynamicSessionMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: SessionBindings.SESSION_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicSessionMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic session map.
     *
     * @static
     * @returns {SocketMap} A new instance of a `Map`.
     * @memberof DynamicSessionMapProvider
     */
    static value(): SessionMap {
        return new Map();
    }
}
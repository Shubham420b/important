import { bind, BindingScope, ContextTags } from "@loopback/core";
import { MPSKBindings } from "../keys";
import { MPSKRequestMap } from "../types";

/**
 * A provider for a dynamic MPSK request map. This class is bound to the application context
 * using the `MPSKBindings.MPSK_REQUEST_MAP` key and is a singleton scope.
 *
 * @class DynamicMPSKRequestMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: MPSKBindings.MPSK_REQUEST_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicMPSKRequestMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic MPSK request map.
     *
     * @static
     * @returns {MPSKRequestMap} A new instance of a `Map`.
     * @memberof DynamicMPSKRequestMapProvider
     */
    static value(): MPSKRequestMap {
        return new Map();
    }
}

import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWRequestMap } from "../types";

/**
 * A provider for a dynamic cgw map. This class is bound to the application context
 * using the `CGWBindings.CGW_REQUEST_MAP` key and is a singleton scope.
 *
 * @class DynamicCGWRequestMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_REQUEST_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWRequestMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic cgw map.
     *
     * @static
     * @returns {CGWRequestMap} A new instance of a `Map`.
     * @memberof DynamicCGWRequestMapProvider
     */
    static value(): CGWRequestMap {
        return new Map();
    }
}
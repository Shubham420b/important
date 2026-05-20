import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWSitePartitionMap } from "../types";

/**
 * A provider for a dynamic cgw site partition map. This class is bound to the application context
 * using the `CGWBindings.CGW_SITE_PARTITION_MAP` key and is a singleton scope.
 *
 * @class DynamicCGWSitePartitionMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_SITE_PARTITION_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWSitePartitionMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic cgw site partition map.
     *
     * @static
     * @returns {CGWSitePartitionMap} A new instance of a `Map`.
     * @memberof DynamicCGWSitePartitionMapProvider
     */
    static value(): CGWSitePartitionMap {
        return new Map();
    }
}

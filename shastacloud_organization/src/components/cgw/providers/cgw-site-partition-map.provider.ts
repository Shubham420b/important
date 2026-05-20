import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWRequestMap, CGWSitePartitionMap } from "../types";

/**
 * A provider for a dynamic cgw map. This class is bound to the application context
 * using the `CGWBindings.CGW_PARTITION_MAP` key and is a singleton scope.
 *
 * @class DynamicCGWSitePartitionMapProvider
 */
@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_PARTITION_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWSitePartitionMapProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic cgw map.
     *
     * @static
     * @returns {CGWRequestMap} A new instance of a `Map`.
     * @memberof DynamicCGWSitePartitionMapProvider
     */
    static value(): CGWSitePartitionMap {
        return new Map();
    }
}
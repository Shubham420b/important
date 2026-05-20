import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWTopicInfoMap } from "../types";

/**
 * A provider for a dynamic cgw map. This class is bound to the application context
 * using the `CGWBindings.CGW_TOPIC_INFO_MAP` key and is a singleton scope.
 *
 * @class DynamicCGWTopicInfoProvider
 */
@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_TOPIC_INFO_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWTopicInfoProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic cgw map.
     *
     * @static
     * @returns {CGWTopicInfoMap} A new instance of a `Map`.
     * @memberof DynamicCGWTopicInfoMapProvider
     */
    static value(): CGWTopicInfoMap {
        return new Map();
    }
}
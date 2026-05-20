import { bind, BindingScope, ContextTags } from "@loopback/core";
import { MPSKBindings } from "../keys";
import { MPSKTopicInfoMap } from "../types";

/**
 * A provider for a dynamic MPSK topic info map. This class is bound to the application context
 * using the `MPSKBindings.MPSK_TOPIC_INFO_MAP` key and is a singleton scope.
 *
 * @class DynamicMPSKTopicInfoProvider
 */
@bind({
    tags: { [ContextTags.KEY]: MPSKBindings.MPSK_TOPIC_INFO_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicMPSKTopicInfoProvider {
    /**
     * Returns a new instance of a `Map` representing a dynamic MPSK topic info map.
     *
     * @static
     * @returns {MPSKTopicInfoMap} A new instance of a `Map`.
     * @memberof DynamicMPSKTopicInfoProvider
     */
    static value(): MPSKTopicInfoMap {
        return new Map();
    }
}

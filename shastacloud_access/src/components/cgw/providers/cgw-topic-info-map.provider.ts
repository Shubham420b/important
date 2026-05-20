import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWTopicInfoMap } from "../types";

@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_TOPIC_INFO_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWTopicInfoProvider {
    static value(): CGWTopicInfoMap {
        return new Map();
    }
}

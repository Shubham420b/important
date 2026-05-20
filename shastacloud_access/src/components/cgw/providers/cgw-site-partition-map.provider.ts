import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWSitePartitionMap } from "../types";

@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_SITE_PARTITION_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWSitePartitionMapProvider {
    static value(): CGWSitePartitionMap {
        return new Map();
    }
}

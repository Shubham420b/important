import { bind, BindingScope, ContextTags } from "@loopback/core";
import { CGWBindings } from "../keys";
import { CGWRequestMap } from "../types";

@bind({
    tags: { [ContextTags.KEY]: CGWBindings.CGW_REQUEST_MAP },
    scope: BindingScope.SINGLETON,
})
export class DynamicCGWRequestMapProvider {
    static value(): CGWRequestMap {
        return new Map();
    }
}

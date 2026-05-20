import {bind, BindingScope, ContextTags} from "@loopback/core";
import {CGWBindings} from "../keys";
import {CGWRequestV2Map} from "../types";

@bind({
  tags: {[ContextTags.KEY]: CGWBindings.CGW_REQUEST_V2_MAP},
  scope: BindingScope.SINGLETON,
})
export class DynamicCGWRequestV2MapProvider {
  static value(): CGWRequestV2Map {
    return new Map();
  }
}

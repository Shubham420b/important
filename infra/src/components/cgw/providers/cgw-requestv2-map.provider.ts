import {bind, BindingScope, ContextTags} from "@loopback/core";
import {CGWBindings} from "../keys";
import {CGWRequestV2Map} from "../types";

/**
 * A provider for a dynamic cgw map. This class is bound to the application context
 * using the `CGWBindings.CGW_REQUEST_V2_MAP` key and is a singleton scope.
 *
 * @class DynamicCGWRequestMapProvider
 */
@bind({
  tags: {[ContextTags.KEY]: CGWBindings.CGW_REQUEST_V2_MAP},
  scope: BindingScope.SINGLETON,
})
export class DynamicCGWRequestV2MapProvider {
  /**
   * Returns a new instance of a `Map` representing a dynamic cgw map.
   *
   * @static
   * @returns {CGWRequestV2Map} A new instance of a `Map`.
   * @memberof DynamicCGWRequestV2MapProvider
   */
  static value(): CGWRequestV2Map {
    return new Map();
  }
}

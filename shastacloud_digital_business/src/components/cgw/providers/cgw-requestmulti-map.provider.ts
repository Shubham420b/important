import {bind, BindingScope, ContextTags} from '@loopback/core';
import {CGWBindings} from '../keys';
import {CGWRequestMultiMap} from '../types';

@bind({
  tags: {[ContextTags.KEY]: CGWBindings.CGW_REQUEST_MULTI_MAP},
  scope: BindingScope.SINGLETON,
})
export class CGWRequestMultiMapProvider {
  static value(): CGWRequestMultiMap {
    return new Map();
  }
}

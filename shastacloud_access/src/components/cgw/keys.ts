import {BindingKey} from "@loopback/core";
import {CGWComponent} from "./cgw.component";
import {CGWRequestMap, CGWTopicInfoMap, CGWRequestV2Map, CGWSitePartitionMap} from "./types";
import {CGWAPI, CGWRequestHandler, CGWResponseHandler} from "./services";

export namespace CGWBindings {
  export const COMPONENT = BindingKey.create<CGWComponent>('components.CGWComponent');

  export const CGW_ENABLED = BindingKey.create<boolean>('cgw.Enabled');

  export const CGW_TOPIC_INFO_MAP = BindingKey.create<CGWTopicInfoMap>('cgw.CGWTopicInfoMap');

  export const CGW_REQUEST_MAP = BindingKey.create<CGWRequestMap>('cgw.CGWRequestMap')
  export const CGW_REQUEST_V2_MAP = BindingKey.create<CGWRequestV2Map>('cgw.CGWRequestV2Map')

  export const CGW_SITE_PARTITION_MAP = BindingKey.create<CGWSitePartitionMap>('cgw.sitePartitionMap');

  export const CGW_RES_HANDLER = BindingKey.create<CGWResponseHandler>('cgw.CGWResponseHandler')

  export const CGW_REQ_HANDLER = BindingKey.create<CGWRequestHandler>('cgw.CGWRequestHandler')

  export const CGW_API = BindingKey.create<CGWAPI>('cgw.CGWAPI')
}

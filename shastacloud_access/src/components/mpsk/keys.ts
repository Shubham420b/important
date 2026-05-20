import {BindingKey} from "@loopback/core";
import type {MPSKComponent} from "./mpsk.component";
import type {MPSKRequestMap, MPSKTopicInfoMap} from "./types";
import { MPSKAPI, MPSKRequestHandler, MPSKResponseHandler } from "./services";


/**
 * This namespace contains constants representing binding keys for various MPSK-related components.
 */

export namespace MPSKBindings {

  /**
   * This function creates a binding key for the MPSKComponent instance.
   *
   * @remarks
   * The `MPSKComponent` is a core component of the Multi Pre-Shared Key (MPSK) functionality in the application.
   * This binding key can be used to inject an instance of `MPSKComponent` into other parts of the application.
   *
   * @returns A binding key for the MPSKComponent instance.
   */
  export const COMPONENT = BindingKey.create<MPSKComponent>('components.MPSKComponent');

  /**
   * This function creates a binding key for a map of MPSK topic information.
   *
   * @remarks
   * This binding key can be used to inject a map of MPSK topic information into other parts of the application.
   * The map contains information about each MPSK topic, such as group ID, member ID, and timestamp.
   *
   * @returns A binding key for the MPSK topic information map.
   */
  export const MPSK_TOPIC_INFO_MAP = BindingKey.create<MPSKTopicInfoMap>('mpsk.MPSKTopicInfoMap');

  /**
  * This function creates a binding key for a map of MPSK request information.
  *
  * @remarks
  * This binding key can be used to inject a map of MPSK request information into other parts of the application.
  * The map contains pending requests with resolve/reject functions and timeout handlers.
  *
  * @returns A binding key for the MPSK request information map.
  */
  export const MPSK_REQUEST_MAP = BindingKey.create<MPSKRequestMap>('mpsk.MPSKRequestMap')

  /**
   * This function creates a binding key for an MPSK response handler.
   *
   * @remarks
   * The MPSK response handler is responsible for processing and handling responses received from the MPSK service via Kafka.
   * This binding key can be used to inject an instance of `MPSKResponseHandler` into other parts of the application.
   *
   * @returns A binding key for the MPSK response handler.
   */
  export const MPSK_RES_HANDLER = BindingKey.create<MPSKResponseHandler>('mpsk.MPSKResponseHandler')

  /**
   * This function creates a binding key for an MPSK request handler.
   *
   * @remarks
   * The MPSK request handler is responsible for preparing and sending requests to the MPSK service via Kafka.
   * This binding key can be used to inject an instance of `MPSKRequestHandler` into other parts of the application.
   *
   * @returns A binding key for the MPSK request handler.
   */
  export const MPSK_REQ_HANDLER = BindingKey.create<MPSKRequestHandler>('mpsk.MPSKRequestHandler')

  /**
   * This function creates a binding key for the MPSK API instance.
   *
   * @remarks
   * The `MPSK_API` binding key is used to inject an instance of `MPSKAPI` into other parts of the application.
   * The `MPSKAPI` class represents the API for interacting with the MPSK service.
   *
   * @returns A binding key for the MPSK API instance.
   */
  export const MPSK_API = BindingKey.create<MPSKAPI>('mpsk.MPSKAPI')
}

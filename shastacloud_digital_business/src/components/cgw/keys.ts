import { BindingKey } from "@loopback/core";
import { CGWComponent } from "./cgw.component";
import { CGWRequestMap, CGWRequestMultiMap, CGWRequestV2Map, CGWSitePartitionMap, CGWTopicInfoMap } from "./types";
import { CGWAPI, CGWRequestHandler, CGWResponseHandler } from "./services";

/**
 * This namespace contains constants representing binding keys for various CGW-related components.
 */

export namespace CGWBindings {

    /**
     * This function creates a binding key for the CGWComponent instance.
     *
     * @remarks
     * The `CGWComponent` is a core component of the Cloud Gateway (CGW) functionality in the application.
     * This binding key can be used to inject an instance of `CGWComponent` into other parts of the application.
     *
     * @returns A binding key for the CGWComponent instance.
     * The returned binding key can be used to bind an instance of `CGWComponent` to the application's dependency injection container.
     * This allows other parts of the application to access and utilize the CGWComponent's functionality.
     */
    export const COMPONENT = BindingKey.create<CGWComponent>('components.CGWComponent');

    /**
     * This function creates a binding key for a boolean value indicating whether CGW (Cloud Gateway) is enabled.
     *
     * @remarks
     * This binding key can be used to inject a boolean value indicating whether CGW is enabled into other parts of the application.
     *
     * @returns A binding key for the CGW enabled status.
     */
    export const CGW_ENABLED = BindingKey.create<boolean>('cgw.Enabled');

    /**
     * This function creates a binding key for a map of CGW topic information.
     *
     * @remarks
     * This binding key can be used to inject a map of CGW topic information into other parts of the application.
     * The map should contain information about each CGW topic, such as its name, description, and any other relevant details.
     *
     * @returns A binding key for the CGW topic information map.
     */
    export const CGW_TOPIC_INFO_MAP = BindingKey.create<CGWTopicInfoMap>('cgw.CGWTopicInfoMap');

    /**
    * This function creates a binding key for a map of CGW request information.
    *
    * @remarks
    * This binding key can be used to inject a map of CGW request information into other parts of the application.
    * The map should contain information about each CGW request, such as its type, parameters, and any other relevant details.
    *
    * @returns A binding key for the CGW request information map.
    * The returned binding key can be used to bind an instance of `CGWRequestMap` to the application's dependency injection container.
    * This allows other parts of the application to access and utilize the CGW request information map.
    */
    export const CGW_REQUEST_MAP = BindingKey.create<CGWRequestMap>('cgw.CGWRequestMap')
    export const CGW_REQUEST_V2_MAP = BindingKey.create<CGWRequestV2Map>('cgw.CGWRequestV2Map')
    export const CGW_REQUEST_MULTI_MAP = BindingKey.create<CGWRequestMultiMap>('cgw.CGWRequestMultiMap')
     /**
   * This function creates a binding key for a map of CGW site partition information.
   *
   * @remarks
   * This binding key can be used to inject a map of CGW site partition information into other parts of the application.
   * The map should contain information about each CGW site partition, such as its name, description, and any other relevant details.
   *
   * @returns A binding key for the CGW site partition information map.
   */
   export const CGW_SITE_PARTITION_MAP = BindingKey.create<CGWSitePartitionMap>('cgw.sitePartitionMap');

    /**
     * This function creates a binding key for a CGW response handler.
     *
     * @remarks
     * The CGW response handler is responsible for processing and handling responses received from the CGW (Cloud Gateway) API.
     * This binding key can be used to inject an instance of `CGWResponseHandler` into other parts of the application.
     *
     * @returns A binding key for the CGW response handler.
     * The returned binding key can be used to bind an instance of `CGWResponseHandler` to the application's dependency injection container.
     * This allows other parts of the application to access and utilize the CGW response handler.
     */
    export const CGW_RES_HANDLER = BindingKey.create<CGWResponseHandler>('cgw.CGWResponseHandler')

    /**
     * This function creates a binding key for a CGW request handler.
     *
     * @remarks
     * The CGW request handler is responsible for preparing and sending requests to the CGW (Cloud Gateway) API.
     * This binding key can be used to inject an instance of `CGWRequestHandler` into other parts of the application.
     *
     * @returns A binding key for the CGW request handler.
     * The returned binding key can be used to bind an instance of `CGWRequestHandler` to the application's dependency injection container.
     * This allows other parts of the application to access and utilize the CGW request handler.
     */
    export const CGW_REQ_HANDLER = BindingKey.create<CGWRequestHandler>('cgw.CGWRequestHandler')

    /**
     * This function creates a binding key for the CGW (Cloud Gateway) API instance.
     *
     * @remarks
     * The `CGW_API` binding key is used to inject an instance of `CGWAPI` into other parts of the application.
     * The `CGWAPI` class represents the API for interacting with the CGW (Cloud Gateway) service.
     *
     * @returns A binding key for the CGW API instance.
     * The returned binding key can be used to bind an instance of `CGWAPI` to the application's dependency injection container.
     * This allows other parts of the application to access and utilize the CGW API functionality.
     */
    export const CGW_API = BindingKey.create<CGWAPI>('cgw.CGWAPI')


}

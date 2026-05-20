import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { CGWBindings } from "./keys";
import { ConfigMap } from "./config";
import { DynamicCGWRequestMapProvider, DynamicCGWSitePartitionMapProvider, DynamicCGWTopicInfoProvider } from "./providers";
import { CGWAPI, CGWRequestHandler, CGWResponseHandler } from "./services";
import {DynamicCGWRequestV2MapProvider} from './providers/cgw-requestv2-map.provider';
import {CGWRequestMultiMapProvider} from './providers/cgw-requestmulti-map.provider';


@injectable({tags: {[ContextTags.KEY]: CGWBindings.COMPONENT}, scope: BindingScope.SINGLETON})
/**
 * Represents the CGW (Cloud Gateway) component in the application.
 * This component is responsible for managing the services, providers, and bindings related to the CGW functionality.
 *
 * @class CGWComponent
 * @implements {Component}
 */
export class CGWComponent implements Component {

    /**
     * An array of service or provider classes for the CGW component.
     * These services and providers provide the necessary functionality for handling CGW requests and responses.
     *
     * @type {ServiceOrProviderClass[]}
     * @memberof CGWComponent
     */
    services: ServiceOrProviderClass[] = [
        DynamicCGWTopicInfoProvider,
        DynamicCGWRequestMapProvider,
        DynamicCGWRequestV2MapProvider,
        CGWRequestMultiMapProvider,
        DynamicCGWSitePartitionMapProvider,
        CGWResponseHandler,
        CGWRequestHandler,
        CGWAPI
    ];

    /**
     * An array of bindings for the CGW component.
     * These bindings map configuration keys to their corresponding configuration values.
     *
     * @type {Binding<any>[]}
     * @memberof CGWComponent
     */
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
}

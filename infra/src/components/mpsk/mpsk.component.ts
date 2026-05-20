import {BindingScope, Component, ContextTags, injectable, ServiceOrProviderClass} from "@loopback/core";
import {MPSKBindings} from "./keys";
import {DynamicMPSKRequestMapProvider, DynamicMPSKTopicInfoProvider} from "./providers";
import {MPSKAPI, MPSKRequestHandler, MPSKResponseHandler} from "./services";


@injectable({tags: {[ContextTags.KEY]: MPSKBindings.COMPONENT}, scope: BindingScope.SINGLETON})
/**
 * Represents the MPSK (Multi Pre-Shared Key) component in the application.
 * This component is responsible for managing the services, providers, and bindings related to the MPSK functionality.
 *
 * @class MPSKComponent
 * @implements {Component}
 */
export class MPSKComponent implements Component {

  /**
   * An array of service or provider classes for the MPSK component.
   * These services and providers provide the necessary functionality for handling MPSK requests and responses.
   *
   * @type {ServiceOrProviderClass[]}
   * @memberof MPSKComponent
   */
  services: ServiceOrProviderClass[] = [
    DynamicMPSKTopicInfoProvider,
    DynamicMPSKRequestMapProvider,
    MPSKResponseHandler,
    MPSKRequestHandler,
    MPSKAPI
  ];
}

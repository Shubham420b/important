import {Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass} from "@loopback/core";
import {CGWBindings} from "./keys";
import {ConfigMap} from "./config";
import {DynamicCGWRequestMapProvider, DynamicCGWTopicInfoProvider, DynamicCGWRequestV2MapProvider, DynamicCGWSitePartitionMapProvider} from "./providers";
import {CGWAPI, CGWRequestHandler, CGWResponseHandler} from "./services";


@injectable({tags: {[ContextTags.KEY]: CGWBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class CGWComponent implements Component {

  services: ServiceOrProviderClass[] = [
    DynamicCGWTopicInfoProvider,
    DynamicCGWRequestMapProvider,
    DynamicCGWRequestV2MapProvider,
    DynamicCGWSitePartitionMapProvider,
    CGWResponseHandler,
    CGWRequestHandler,
    CGWAPI
  ];

  bindings: Binding<any>[] = Object.keys(ConfigMap).map((key: string) => Binding.bind(key).to(ConfigMap[key]()));
}

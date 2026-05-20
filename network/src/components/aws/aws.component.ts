import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { AWSBindings } from "./keys";
import { KafkaClientProvider } from "./providers";
import { ConfigMap } from "./config";
import { KafkaClientHandler} from "./services";

@injectable({ tags: { [ContextTags.KEY]: AWSBindings.COMPONENT }, scope: BindingScope.SINGLETON })
export class AWSComponent implements Component {
    providers: ProviderMap = {
        [AWSBindings.KAFKA_CLIENT.key]: KafkaClientProvider,
    }

    services: ServiceOrProviderClass[] = [
        KafkaClientHandler
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key: string) => Binding.bind(key).to(ConfigMap[key]()));
}

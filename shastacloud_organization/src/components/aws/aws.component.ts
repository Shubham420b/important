import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { AWSBindings } from "./keys";
import { KafkaClientProvider, S3ClientProvider, SESClientProvider } from "./providers";
import { ConfigMap } from "./config";
import { KafkaClientHandler, S3ClientHandler } from "./services";

@injectable({ tags: { [ContextTags.KEY]: AWSBindings.COMPONENT }, scope: BindingScope.SINGLETON })
export class AWSComponent implements Component {
    providers: ProviderMap = {
        [AWSBindings.S3_CLIENT.key]: S3ClientProvider,
        [AWSBindings.SES_CLIENT.key]: SESClientProvider,
        [AWSBindings.KAFKA_CLIENT.key]: KafkaClientProvider,
    }

    services: ServiceOrProviderClass[] = [
        S3ClientHandler,
        KafkaClientHandler
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key: string) => Binding.bind(key).to(ConfigMap[key]()));
}
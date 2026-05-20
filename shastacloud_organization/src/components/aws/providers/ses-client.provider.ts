import { bind, BindingScope, config, ContextTags, inject, Provider } from "@loopback/core";
import { SESClient } from "@aws-sdk/client-ses";
import { AWSBindings } from "../keys";
import { AWSConfig } from "../types";

/**
 * Provides an instance of the AWS SES client.
 *
 * This provider initializes an SES client with the provided AWS region and credentials.
 * The credentials are fetched from environment variables.
 *
 * @class SESClientProvider
 * @implements {Provider<SESClient>}
 * @property {SESClient} sesClient - An instance of the AWS SES client.
 */
@bind({
    tags: { [ContextTags.KEY]: AWSBindings.SES_CLIENT },
    scope: BindingScope.SINGLETON,
})
export class SESClientProvider implements Provider<SESClient> {
    sesClient: SESClient;
    constructor(@inject(AWSBindings.CONFIG) private options: AWSConfig) {
        this.sesClient = new SESClient({
            ...options
        })
    }

    /**
     * Provides an instance of the AWS SES client.
     *
     * @returns {SESClient} An instance of the AWS SES client.
     */
    value(): SESClient {
        return this.sesClient;
    }
}
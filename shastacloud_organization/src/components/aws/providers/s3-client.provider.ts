import { S3Client } from "@aws-sdk/client-s3";
import { bind, BindingScope, ContextTags, inject, Provider } from "@loopback/core";
import { AWSBindings } from "../keys";
import { AWSConfig } from "../types";

/**
 * Provides an instance of the AWS S3 client.
 *
 * This provider initializes an S3 client with the provided AWS region and credentials.
 * The credentials are fetched from environment variables.
 *
 * @class S3ClientProvider
 * @implements {Provider<S3Client>}
 * @property {S3Client} s3Client - An instance of the AWS S3 client.
 */
@bind({
    tags: { [ContextTags.KEY]: AWSBindings.S3_CLIENT },
    scope: BindingScope.SINGLETON,
})
export class S3ClientProvider implements Provider<S3Client> {
    s3Client: S3Client;
    constructor(@inject(AWSBindings.CONFIG) private options: AWSConfig) {
        this.s3Client = new S3Client({
            ...options
        })
    }

    /**
     * Provides an instance of the AWS S3 client.
     *
     * @returns {S3Client} An instance of the AWS S3 client.
     */
    value(): S3Client {
        return this.s3Client;
    }
}
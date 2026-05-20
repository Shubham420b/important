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
            // credentials: {
            //     accessKeyId: 'ASIAUSHO7TFUYYQTIVNF',
            //     secretAccessKey: 'lazVh37J4ufoN4lPlkjJBJpvRFdMjkUJX+O4D4sa',
            //     sessionToken: 'FwoGZXIvYXdzEBEaDJo9yOCRp1/myq4UBSKAAq+HL3GdU1RIBP/+JPHmVIyFY9U4vWV0Qwib2LY7L5H6ELEeKD5zcfJCh/PappwHdfJcoOhlzBM7N95Kj5vG7YyGEGw6De7nSdh8akzvnWEXEa9oGbp0xr2F8I5eyuS395tSt4Rq4KyJgeX6Kddej+JiVCMk7EEI/pbXR8CHk2Duk5GHAWMnkvZ1zF1J2qoixISuQW+4RfNt1V9kR5ZmafOYn5HSSmIQkAy4JvtoouzKKTSctBWMFuV9E6lKpOIxJ5eBUpD1ZBM6RARTI6pp8QTfKGUYRjSOSM11OP4cYC4PQksEeQIDXTgIGDBOLs3ae0TD+M8EZcoQKBySOw6O4REogsODvQYyLQNTgxPjSfn8Y4gG0EK739npO0aCnQo0X5G3eSvEMebceHONfRI1/hTy2oA0AA==',
            // } as any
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

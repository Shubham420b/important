/***
 * 
 * Service class for Handling s3 files
 * @file s3filemanager.service.ts
 * @description Maintain files CRUD operation.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */
import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { AWSBindings } from "../keys";
import { GetObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: AWSBindings.S3_HANDLER},
})
export class S3ClientHandler{
    constructor(
        @inject(AWSBindings.S3_CLIENT) private s3Client: S3Client,        
    ) {
    }

    getPresignedUrl = (fileName: string, purpose: string = 'getObject', input: {} = {}): Promise<string> => {
        return new Promise((resolve: Function, reject: Function) => {
                if (!fileName) {
                    reject('fileName is missing')
                }
                const params = {
                    Bucket: process.env.BUCKET,
                    Key: fileName,
                    ...input
                }
                const command = purpose == 'getObject' ? new GetObjectCommand(params) : new PutObjectCommand(params);
                getSignedUrl(this.s3Client as any, command as any, { expiresIn: 900 })
                    .then((data) => resolve(data))
                    .catch((e) => {
                        reject(e)
                })
        })
    }
}
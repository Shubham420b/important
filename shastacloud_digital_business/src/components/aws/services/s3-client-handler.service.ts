/***
 *
 * Service class for Handling s3 files
 * @file s3filemanager.service.ts
 * @description Maintain files CRUD operation.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */
import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { AuthenticationBindings } from "@loopback/authentication";
import { AWSBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import {DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, PutObjectCommand, S3Client} from '@aws-sdk/client-s3';
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";

@injectable({
    scope: BindingScope.REQUEST,
    tags: {[ContextTags.KEY]: AWSBindings.S3_HANDLER},
})
export class S3ClientHandler extends BaseLogger {
    constructor(
        @inject(AWSBindings.S3_CLIENT) private s3Client: S3Client,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    headObject = (params: any) => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!params?.Key) {
                    this.debug(`headObject: [Key:${params.Key}] Error: fileName is missing`)
                    resolve(null)
                }
                const command = new HeadObjectCommand(params);
                this.s3Client.send(command)
                    .then((response) => {
                        this.info(`headObject: [Key:${params?.Key}] File found`)
                        resolve(response)
                    })
                    .catch((e) => {
                        this.error(`headObject: [Key:${params?.Key}] Error: `,e)
                        reject(e)
                    })
            } catch (e) {
                this.error(`headObject: [Key:${params?.Key}] Error: `,e)
                resolve(null)
            }
        })
    }

    getObject = (params: any) => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!params?.Key) {
                    this.debug(`getObject: [Key:${params.Key}] Error: fileName is missing`)
                    resolve(null)
                }
                const command = new GetObjectCommand(params);
                this.s3Client.send(command)
                    .then((response) => {
                        this.info(`getObject: [Key:${params?.Key}] File found`)
                        resolve(response)
                    })
                    .catch((e) => {
                        this.error(`getObject: [Key:${params?.Key}] Error: `,e)
                        reject(e)
                    })
            } catch (e) {
                this.error(`getObject: [Key:${params?.Key}] Error: `,e)
                resolve(null)
            }
        })
    }

    deleteObject = (params: any) => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!params?.Key) {
                    this.debug(`deleteObject: [Key:${params.Key}] Error: fileName is missing`)
                    resolve(null)
                }
                const command = new DeleteObjectCommand(params);
                this.s3Client.send(command)
                    .then((response) => {
                        this.info(`deleteObject: [Key:${params.Key}] Deleted Successfully`)
                        resolve(response)
                    })
                    .catch((e) => {
                        this.error(`deleteObject: [Key:${params.Key}] Error: `,e)
                        resolve(null)
                    })
            } catch (e) {
                this.error(`deleteObject: [Key:${params.Key}] Error: `,e)
                resolve(null)
            }
        })
    }

    uploadFile = (params: any):Promise<{}> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const command = new PutObjectCommand(params);
                const response = await this.s3Client.send(command);
                resolve({"Location": `https://${params.Bucket}.s3.amazonaws.com/${params.Key}`})
            }catch (e) {
                reject(e)
            }
        })
    }

    // getPresignedUrl = (bucket: string, fileName: string, purpose: string = 'getObject', input: {} = {}): Promise<string> => {
    //     return new Promise((resolve: Function, reject: Function) => {
    //         if (!fileName) {
    //             reject('fileName is missing')
    //         }
    //         const params = {
    //             Bucket: bucket,
    //             Key: fileName,
    //             ...input
    //         }
    //         const command = purpose == 'getObject' ? new GetObjectCommand(params) : new PutObjectCommand(params);
    //         getSignedUrl(this.s3Client as any, command as any, {expiresIn: 900})
    //             .then((data) => resolve(data))
    //             .catch((e) => {
    //                 reject(e)
    //             })
    //     })
    // }

    getPresignedUrl = async (
        bucket: string,
        fileName: string,
        purpose: 'getObject' | 'putObject' = 'getObject',
        input: {customUrl?: boolean; ContentType?: string;[k: string]: any} = {}
    ): Promise<string> => {
        if (!fileName) {
            throw new Error('fileName is missing');
        }

        const {customUrl, ...restInput} = input;

        const params: any = {
            Bucket: bucket,
            Key: fileName,
            ...restInput,
        };

        const command =
            purpose === 'getObject'
                ? new GetObjectCommand(params)
                : new PutObjectCommand(params);

        // Generate presigned URL
        const url = await getSignedUrl(this.s3Client as any, command as any, {
            expiresIn: 900,
        });

        if (!customUrl) return url;

        // Rewrite to Fastly URL
        const fastlyHost = process.env.FASTLY_URL?.replace(/^https?:\/\//, '');
        if (!fastlyHost) throw new Error('FASTLY_URL env var is missing');

        const parsed = new URL(url);

        // Remove unwanted params
        parsed.searchParams.delete("Bucket");

        const query = parsed.searchParams.toString();
        return `${parsed.protocol}//${fastlyHost}/${fileName}${query ? `?${query}` : ''}`;

    };


}

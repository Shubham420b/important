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
import { AbortMultipartUploadCommand, CompleteMultipartUploadCommand, CreateMultipartUploadCommand, DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, HeadObjectCommand, ListObjectsCommand, PutObjectCommand, S3Client, UploadPartCommand } from "@aws-sdk/client-s3";
import { AuthenticationBindings } from "@loopback/authentication";
import { AWSBindings } from "../keys";
import { BaseLogger } from "../../../logging";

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

    getPresignedUrl = (fileName: string, purpose: string = 'getObject', input: {} = {}): Promise<string> => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!fileName) {
                    this.error(`getPresignedUrl: [Key:${fileName}] Error: fileName is missing`)
                    resolve('')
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
                        this.error(`getPresignedUrl: ${purpose}: [Key:${fileName}] Error: `, e)
                        reject(e)
                    })

            } catch (e) {
                this.error(`getPresignedUrl: ${purpose}: [Key:${fileName}] Error: ${Util.stringifyError(e)}`)
                reject(e)
            }
        })
    }
    exists = (fileName: string, input: {} = {}): Promise<boolean> => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!fileName) {
                    resolve(false)
                }
                const command = new HeadObjectCommand({
                    Bucket: process.env.BUCKET,
                    Key: fileName,
                    ...input
                });
                this.s3Client.send(command)
                    .then((_) => resolve(true))
                    .catch((_) => resolve(false))
            } catch (e) {
                this.error(`exists: [Key:${fileName}] Error: `,e)
                reject(e)
            }
        })
    }
    deleteObject = (fileName: string, input:{} = {}) => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!fileName) {
                    this.debug(`deleteObject: [Key:${fileName}] Error: fileName is missing`)
                    resolve(null)
                }
                const command = new DeleteObjectCommand({
                    Bucket: process.env.BUCKET,
                    Key: fileName,
                    ...input
                });
                this.s3Client.send(command)
                    .then((response) => {
                        this.info(`deleteObject: [Key:${fileName}] Deleted Successfully`)
                        resolve(response)
                    })
                    .catch((e) => {
                        this.error(`deleteObject: [Key:${fileName}] Error: `,e)
                        resolve(null)
                    })
            } catch (e) {
                this.error(`deleteObject: [Key:${fileName}] Error: `,e)
                resolve(null)
            }
        })
    }
    deleteOrg = (id: number) => {
        return this.deleteFolder(id, 'orgId', process.env.ORG_FOLDER)
    }
    deleteIdentity = (id: string) => {
        return this.deleteFolder(id, 'identityId', process.env.IDENTITY_FOLDER)
    }
    uploadFile = (params: any):Promise<{}> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const command = new PutObjectCommand(params);
                const response = await this.s3Client.send(command);
                resolve(response)
            }catch (e) {
                reject(e)
            }
        })
    }
    createMultipartUpload = (params: any):Promise<{UploadId: string}> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const command = new CreateMultipartUploadCommand(params);
                const response = await this.s3Client.send(command);
                resolve(response)
            }catch (e) {
                reject(e)
            }
        })
    }
    abortMultipartUpload = (params: any):Promise<any> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const command = new AbortMultipartUploadCommand(params);
                const response = await this.s3Client.send(command);
                resolve(response)
            }catch (e) {
                reject(e)
            }
        })
    }
    completeMultipartUpload = (params: any):Promise<{Location: string}> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const command = new CompleteMultipartUploadCommand(params);                
                const response = await this.s3Client.send(command);
                resolve(response)
            }catch (e) {
                reject(e)
            }
        })
    }

    getPartUploadUrl = (params: any):Promise<string> => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try{
                const cmd = new UploadPartCommand(params);
                const signedUrl = await getSignedUrl(this.s3Client as any, cmd as any, {
                    expiresIn: 60 * 30,
                });
                resolve(signedUrl)
            }catch (e) {
                reject(e)
            }
        })
    }
    
    private deleteFolder = (id: any, identifier: string = '', folder: string = '') => {
        return new Promise(async (resolve: Function, reject: Function) => {
            try {
                if (!id || !folder) {
                    this.debug(`deleteFolder: [${identifier}:${id}] Error: fileName or id is missing`)
                    resolve(null)
                    return
                }
                const fileList: any = await this.listFiles(id, identifier, folder);
                if (fileList.length) {
                    const command = new DeleteObjectsCommand({Bucket: process.env.BUCKET, Delete: {Objects: fileList.map((it:string) => {return {Key: it}})}});
                    const response = await this.s3Client.send(command);
                    await this.deleteObject(`${folder}/${id}`)
                    this.info(`deleteFolder: [${identifier}:${id}] Succesfully Deleted`)
                }
                resolve(null)
            } catch (e) {
                this.error(`deleteFolder: [${identifier}:${id}] Error: `, e)
                resolve(null)
            }
        })
    }
    private listFiles = (id: any, identifier: string = '', folder: string = '') => {
        return new Promise((resolve: Function, reject: Function) => {
            try {
                if (!id || !folder) {
                    resolve([])
                    return
                }
                const command = new ListObjectsCommand({
                    Bucket: process.env.BUCKET,
                    Prefix: `${folder}/${id}/`
                });
                this.s3Client.send(command)
                .then((response) => {
                    const fileList: any = response?.Contents?.map((item: any) => item["Key"] || undefined)
                    this.debug(`listFiles: [${identifier}:${id}] Successfully Fetched, response: ${JSON.stringify(fileList)}`)
                    resolve(fileList)
                }).catch(e => {
                    this.error(`listFiles: [${identifier}:${id}] Error: `,e)
                    resolve([])
                })
            } catch (e) {
                this.error(`listFiles: [${identifier}:${id}] Error: `,e)
                resolve([])
            }
        })
    }
}
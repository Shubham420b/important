/***
 *
 * Controller class for maintaining files on s3
 * @file s3filemanager.controller.ts
 * @description maintaining files on s3.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */
import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    del,
    get,
    param,
    post,
    requestBody,
    response,
    SchemaObject,
    tags,
} from "@loopback/rest";
import {
    fileuploadProp,
    orgIdPathProperty,
    userIdPathProperty,
} from "../../models";
import {
    OrgUtility
} from "../../services";

import { BaseLogger } from "../../logging";
import { AWSBindings,CacheBindings,OrgCache,S3ClientHandler } from "../../components";

@tags("APIs")
export class S3ClientHandlerController extends BaseLogger {
    constructor(
        @inject(AWSBindings.S3_HANDLER)
        protected s3fileManager: S3ClientHandler,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("/organization/{id}/logo")
    @response(200, {
        description: "Get presigned url for putObject",
        content: {
            "application/json": {
                schema: {
                    type: "string",
                },
            },
        },
    })
    async putObject(
        @param(orgIdPathProperty) id: number,
        @param({
            name: "purpose",
            in: "query",
            description: "Type of the Purpose to signedurl",
            required: true,
            schema: { type: "string",default: "get", enum: ["get", "put"] },
        })
        purpose: string,
        @inject(CacheBindings.ORG_CACHE)
        orgCache: OrgCache,
    ): Promise<string | undefined> {
        const identId = this.currentUser.identityId;
        try {
            await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId, id);
            if (
                purpose == "put" && !this.currentUser.systemPermission?.includes(PERMISSION.ORG.UPDATE)
            ) {
                this.debug(`You don't have sufficient permissions to access the organization, as current user is not an admin`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }
            const orgData = await orgCache.get(id)
            let mspId: number = id;
            if (purpose == 'get' && (orgData?.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID)) {
                mspId = orgData?.mspId;
            }
            else if (purpose == 'put') {
                return this.s3fileManager.getPresignedUrl(`${process.env.ORG_FOLDER}/image-${id}.png`, 'putObject')
            }
            const isExist = await this.s3fileManager.exists(`${process.env.ORG_FOLDER}/image-${mspId}.png`)
            return isExist ? await this.s3fileManager.getPresignedUrl(`${process.env.ORG_FOLDER}/image-${mspId}.png`, 'getObject') : ''
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("/organization/{id}/upload")
    @response(200, {
        description: "Get presigned url for putObject",
        content: {
            "application/json": {
                schema: {
                    type: "string",
                },
            },
        },
    })
    async uploadObject(
        @param(orgIdPathProperty) id: number,
        @param({
            name: "filename",
            in: "query",
            description: "filename",
            required: true,
            schema: { type: "string", maxLength: 200 },
        })
        filename: string,
        @param({
            name: "extenstion",
            in: "query",
            description: "Type of file",
            required: true,
            schema: { type: "string" },
        })
        extension: string,
        @param({
            name: "folder",
            in: "query",
            description: "folder name",
            required: true,
            schema: { type: "string", enum: ["ticket", "infrastructure", "layout", "floorplan", "venue", "po"] },
        })
        folder: string,
        @param({
            name: "purpose",
            in: "query",
            description: "Type of the Purpose to signedurl",
            required: true,
            schema: { type: "string" },
        })
        purpose: string,
        @param({
            name: "withoutTimestamp",
            in: "query",
            description: "fileName without timestamp",
            schema: { type: "boolean", default: false, enum: [false, true] },
        })
        withoutTimestamp: boolean,
        @param({
            name: "thumbnail",
            in: "query",
            description: "thumbnail",
            schema: { type: "boolean", default: false, enum: [false, true] },
        })
        thumbnail: boolean,

    ): Promise<string | undefined> {
        const identId = this.currentUser.identityId;
        try {
            if (purpose != "get" && purpose != "put") {
                this.error(`Invalid Purpose: ${purpose}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PURPOSE,
                    ErrorCode.INVALID_PURPOSE,
                )
            }

            const valid = await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId, id);

            if (!valid) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            var timestamp = new Date().getTime();
            let fileLocation: string = '';
            if (folder != 'layout' && folder != 'floorplan') {
                if(thumbnail && folder == 'infrastructure'){
                    folder = 'infrastructure-resized'
                }
                if(folder == 'venue'){
                    
                    const fileNameSplit: any = filename.split('-');
                    const venueId = fileNameSplit.length ? fileNameSplit[fileNameSplit.length-1] : 0;
                    if(!isNaN(venueId) && venueId){
                        filename = 'venue-street-view';
                        fileLocation = withoutTimestamp == true ? `${folder}/${venueId}/${filename}.${extension}` : `${folder}/${venueId}/${filename}-${timestamp}.${extension}`;
                    }else
                        fileLocation = withoutTimestamp == true ? `${folder}/${filename}.${extension}` : `${folder}/${filename}-${timestamp}.${extension}`;
                }else if(folder == 'po'){
                    fileLocation = withoutTimestamp == true ? `${folder}/${id}/${filename}.${extension}` : `${folder}/${id}/${filename}-${timestamp}.${extension}`;
                }else{
                    fileLocation = withoutTimestamp == true ? `${folder}/${filename}.${extension}` : `${folder}/${filename}-${timestamp}.${extension}`;
                }
                
            } else {
                if(folder == 'floorplan'){
                    if(thumbnail){
                        folder = 'resized-floorplan'
                    }

                    const _fileName = extension == 'obj' ? 'obj-3d' : (extension == 'usdz' ? 'file' : 'floorplan');
                    const fileNameSplit: any = filename.split('-');
                    if (!fileNameSplit[1]) {
                        fileLocation = withoutTimestamp == true ? `${folder}/${folder}/${_fileName}.${extension}` : `${folder}/${folder}/${_fileName}-${timestamp}.${extension}`;
                    } else {
                        fileLocation = withoutTimestamp == true ? `${folder}/${fileNameSplit[1]}/${_fileName}.${extension}` : `${folder}/${fileNameSplit[1]}/${_fileName}-${timestamp}.${extension}`;
                    }
                }else{
                    if(thumbnail){
                        folder = 'resized-layout'
                    }
                    const _fileName = extension == 'obj' ? 'obj-3d' : (extension == 'usdz' ? 'file' : 'PNG');
                    const fileNameSplit: any = filename.split('-');
                    if (!fileNameSplit[1]) {
                        fileLocation = withoutTimestamp == true ? `${folder}/${folder}/${_fileName}.${extension}` : `${folder}/${folder}/${_fileName}-${timestamp}.${extension}`;
                    } else {
                        fileLocation = withoutTimestamp == true ? `${folder}/${fileNameSplit[1]}/${_fileName}.${extension}` : `${folder}/${fileNameSplit[1]}/${_fileName}-${timestamp}.${extension}`;
                    }
                }
                
            }
            const url: any = await this.s3fileManager.getPresignedUrl(fileLocation, purpose == 'get' ? 'getObject' : 'putObject')

            return url;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.UPDATE] },
    })
    @del("/organization/{id}/assets")
    @response(200, {
        description: "Delete assets",
        content: {
            "application/json": {
                schema: {
                    type: "string",
                },
            },
        },
    })
    async deleteFileObject(
        @param(orgIdPathProperty) id: number,

        @param({
            name: 'filePath',
            in: 'query',
            description: 'Full file path',
            required: true,
            schema: { type: 'string', maxLength: 200, },
        })
        filePath: string

    ): Promise<void | undefined> {
        const identId = this.currentUser.identityId;
        try {
            if(!/^(ticket|infrastructure|layout|floorplan|venue|po|infrastructure-resized|resized-floorplan|resized-layout)\/.*?\..+$/.test(filePath)){
                this.debug(`Path validation failed `,filePath)
                Util.throwCustomError(422, 'Invalid filePath received in the request','VALIDATION_FAILED' as any)
            }
            const valid = await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId, id);

            if (!valid) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            // var timestamp = new Date().getTime();
            // let fileLocation: string = '';
            // if (folder != 'layout' && folder != 'floorplan') {
            //     if(folder == 'venue'){
                    
            //         const fileNameSplit: any = filename.split('-');
            //         const venueId = fileNameSplit.length ? fileNameSplit[fileNameSplit.length-1] : 0;
            //         if(!isNaN(venueId) && venueId){
            //             filename = 'venue-street-view';
            //             fileLocation = `${folder}/${venueId}/${filename}`
            //         }else
            //             fileLocation = `${folder}/${filename}`;
            //     }else if(folder == 'po'){
            //         fileLocation = `${folder}/${id}/${filename}`;
            //     }else{
            //         fileLocation = `${folder}/${filename}`;
            //     }
                
            // } else {
            //     // if(folder == 'floorplan'){


            //     //     const _fileName = extension == 'obj' ? 'obj-3d' : (extension == 'usdz' ? 'file' : 'floorplan');
            //     //     const fileNameSplit: any = filename.split('-');
            //     //     if (!fileNameSplit[1]) {
            //     //         fileLocation = withoutTimestamp == true ? `${folder}/${folder}/${_fileName}.${extension}` : `${folder}/${folder}/${_fileName}-${timestamp}.${extension}`;
            //     //     } else {
            //     //         fileLocation = withoutTimestamp == true ? `${folder}/${fileNameSplit[1]}/${_fileName}.${extension}` : `${folder}/${fileNameSplit[1]}/${_fileName}-${timestamp}.${extension}`;
            //     //     }
            //     // }else{

            //     //     const _fileName = extension == 'obj' ? 'obj-3d' : (extension == 'usdz' ? 'file' : 'PNG');
            //     //     const fileNameSplit: any = filename.split('-');
            //     //     if (!fileNameSplit[1]) {
            //     //         fileLocation = `${folder}/${folder}/${_fileName}.${extension}`
            //     //     } else {
            //     //         fileLocation = `${folder}/${fileNameSplit[1]}/${_fileName}.${extension}`
            //     //     }
            //     // }
                
            // }
            await this.s3fileManager.deleteObject(filePath)

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.UPDATE] },
    })
    @del("/organization/{id}/logo")
    @response(204, {
        description: "Delete organization logo",
        content: {
            "application/json": {
                schema: {
                    type: "string",
                },
            },
        },
    })
    async deleteObject(@param(orgIdPathProperty) id: number): Promise<void> {
        const identId = this.currentUser.identityId;
        try {

            const valid = await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId, id);

            if (!valid) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            this.s3fileManager.deleteObject(`${process.env.ORG_FOLDER}/image-${id}.png`)

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }



    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
    @get('/identity/{id}/logo')
    @response(200, {
        description: 'Get presigned url for putObject',
        content: {
            'application/json': {
                schema: {
                    type: 'string'
                },
            },
        },
    })
    async putIdentityObject(@param(userIdPathProperty) id: string,
        @param({
            name: 'purpose',
            in: 'query',
            description: 'Type of the Purpose to signedurl',
            required: true,
            schema: { type: 'string' },
        })
        purpose: string
    ): Promise<string | undefined> {
        const identId = this.currentUser.identityId;
        try {
            if (purpose != 'get' && purpose != 'put') {
                this.error(`Invalid Purpose: ${purpose}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PURPOSE,
                    ErrorCode.INVALID_PURPOSE,
                )
            }

            if (this.currentUser.identityId != id && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.VIEW)) {
                this.error(`User is unauthorized`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ACCESS,
                    ErrorCode.INVALID_ACCESS,
                )
            }

            let userDetails: any = await this.orgutil.verifyIdentityIdExist(id);
            if (!userDetails.valid) {
                this.error(`Invalid organization access user: ${identId}`)
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }

            if (purpose == 'put' && !userDetails.isSame && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.UPDATE)) {
                this.error(`Invalid organization access by user ${identId}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }
            let isExist = true
            if (purpose == 'get') {
                isExist = await this.s3fileManager.exists(`${process.env.IDENTITY_FOLDER}/image-${id}.png`)
            }
            return isExist ? await this.s3fileManager.getPresignedUrl(`${process.env.IDENTITY_FOLDER}/image-${id}.png`, purpose == 'get' ? 'getObject' : 'putObject') : ''

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }

    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
    @del('/identity/{id}/logo')
    @response(204, {
        description: 'Delete Identity logo',
        content: {
            'application/json': {
                schema: {
                    type: 'string'
                },
            },
        },
    })
    async deleteIdentityObject(@param(userIdPathProperty) id: string,

    ): Promise<void> {
        const identId = this.currentUser.identityId;
        try {
            if (this.currentUser.identityId != id && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.UPDATE)) {
                this.debug(`User is not having sufficient permissions or unauthorized`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ACCESS,
                    ErrorCode.INVALID_ACCESS,
                )
            }


            let userDetails: any = await this.orgutil.verifyIdentityIdExist(id,);
            if (!userDetails.valid) {
                this.error(`Invalid organization access user: ${identId}`)
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }

            if (!userDetails.isSame && !this.currentUser.systemPermission?.includes(PERMISSION.IDENTITY.UPDATE)) {
                this.error(`Invalid organization access by user ${identId}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }

            this.s3fileManager.deleteObject(`${process.env.IDENTITY_FOLDER}/image-${id}.png`)
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e)
        }

    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.FIRMWARE.MANAGE] },
    })
    @post("/multipart/initiate")
    @response(200, {
        description: "inititate upload",
        content: {
            "application/json": {
                schema: {
                    title: "InitiateUploadResponse",
                    type: "object",
                },
            },
        },
    })
    async initiateUpload(
        @requestBody({
            description: "intitiate upload",
            content: {
                "application/json": {
                    schema: {
                        title: "Initiate-upload",
                        description: "Initiate upload",
                        type: "object",
                        additionalProperties: false,
                        required: ["fileName", "folderName"],
                        properties: Util._objectWithProperties(fileuploadProp, [
                            "fileName",
                            "folderName"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        file: any
    ): Promise<any | null | undefined> {
        try {
            this.info(`Initiate Upload: Request body: ${JSON.stringify(file)}`);
            if (!file) {
                this.error(`Initiate Upload: Empty request body`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY
                );
            }

            const ttl = 30 * 60 * 1000;    // 30min = 30 x 60 x (1000ms or 1s)
            const expires = Date.now() + ttl;
            const command = {
                Bucket: `${process.env.FIRMWARE_BUCKET}`,
                Key: `${file.folderName}/${decodeURIComponent(file.fileName)}`,
               // Expires: new Date(expires)
            };
            const response: {UploadId: string} = await this.s3fileManager.createMultipartUpload(command);
            this.info(`InitiateUpload: uploadId: ${response?.UploadId}`);
            return response?.UploadId
        } catch (e) {
            this.error(`InitiateUpload: Error: `,e)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.FIRMWARE.MANAGE] },
    })
    @get("/multipart/presignedurl")
    @response(200, {
        description: "get presigned url",
        content: {
            "application/json": {
                schema: {
                    title: "getPresignedUrlResponse",
                    type: "object",
                },
            },
        },
    })
    async getUrl(
        @param({
            name: 'fileName',
            in: 'query',
            description: 'fileName',
            required: true,
            schema: { type: 'string' },
        })
        fileName: string,
        @param({
            name: 'folderName',
            in: 'query',
            description: 'folderName',
            required: true,
            schema: { type: 'string' },
        })
        folderName: string,
        @param({
            name: 'uploadId',
            in: 'query',
            description: 'uploadId',
            required: true,
            schema: { type: 'string' },
        })
        uploadId: string,
        @param({
            name: 'totalChunks',
            in: 'query',
            description: 'totalChunks',
            required: true,
            schema: { type: 'string' },
        })
        totalChunks: number
    ): Promise<any | null | undefined> {
        try {
            this.info(`GetPresignedURL: Request params: ${fileName}, ${folderName}, ${uploadId}, ${totalChunks}`);
            let res = [] as any;

            for (let i = 1; i <= totalChunks; i++) {
                let params = {
                    Bucket: `${process.env.FIRMWARE_BUCKET}`,
                    Key: `${folderName}/${decodeURIComponent(fileName)}`,
                    PartNumber: i,
                    UploadId: uploadId
                };
                const preSignedUrl = await this.s3fileManager.getPartUploadUrl(params)
                this.debug(`GetPresignedURL: presignedurl: ${preSignedUrl}`)
                var obj = {} as any;
                obj['partNumber'] = i;
                obj['preSignedUrl'] = preSignedUrl
                res.push(obj)
            }
            return res;
        } catch (e) {
            this.error(`GetPresignedURL: Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.FIRMWARE.MANAGE] },
    })
    @post("/multipart/complete")
    @response(200, {
        description: "complete upload",
        content: {
            "application/json": {
                schema: {
                    title: "completeUploadResponse",
                    type: "object",
                },
            },
        },
    })
    async complete(
        @requestBody({
            description: "complete upload",
            content: {
                "application/json": {
                    schema: {
                        title: "Complete-upload",
                        description: "Complete upload",
                        type: "object",
                        additionalProperties: false,
                        required: ["fileName", "folderName", "uploadId", "parts"],
                        properties: Util._objectWithProperties(fileuploadProp, [
                            "fileName",
                            "folderName",
                            "uploadId",
                            "parts"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        file: any
    ): Promise<any | null | undefined> {
        try {
            this.info(`CompleteUpload: Request body: ${JSON.stringify(file)}`);
            if (!file) {
                this.error(`CompleteUpload: Empty request body`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY
                );
            }
            let params = {
                Bucket: `${process.env.FIRMWARE_BUCKET}`,
                Key: `${file.folderName}/${decodeURIComponent(file.fileName)}`,
                MultipartUpload: {
                    Parts: file.parts
                },
                UploadId: file.uploadId
            };
            const completeUpload = await this.s3fileManager.completeMultipartUpload(params);
            this.info(`CompleteUpload: location: ${completeUpload?.Location}`);
            return completeUpload?.Location
        } catch (e) {
            this.error(`CompleteUpload: Error: `,e)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.FIRMWARE.MANAGE] },
    })
    @post("/multipart/abort")
    @response(200, {
        description: "abort upload",
        content: {
            "application/json": {
                schema: {
                    title: "AbortUploadResponse",
                    type: "object",
                },
            },
        },
    })
    async abort(
        @requestBody({
            description: "abort upload",
            content: {
                "application/json": {
                    schema: {
                        title: "Abort-upload",
                        description: "Abort upload",
                        type: "object",
                        additionalProperties: false,
                        required: ["fileName", "folderName", "uploadId"],
                        properties: Util._objectWithProperties(fileuploadProp, [
                            "fileName",
                            "folderName",
                            "uploadId"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        file: any
    ): Promise<any | null | undefined> {
        try {
            this.info(`AbortUpload: Request body: ${JSON.stringify(file)}`);
            if (!file) {
                this.error(`AbortUpload: Empty request body`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY
                );
            }
            let params = {
                Bucket: `${process.env.FIRMWARE_BUCKET}`,
                Key: `${file.folderName}/${decodeURIComponent(file.fileName)}`,
                UploadId: file.uploadId
            };
            const abortUpload = await this.s3fileManager.abortMultipartUpload(params);
            this.debug(`AbortUpload: response: `,abortUpload);
            return abortUpload;
        } catch (e) {
            this.error(`AbortUpload: Error: `,e)
            Util.throwInternalError(e);
        }
    }
    
}

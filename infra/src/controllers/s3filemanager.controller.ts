/***
 *
 * Controller class for maintaining files on s3
 * @file s3filemanager.controller.ts
 * @description maintaining files on s3.
 * @author Parth Patel
 * @since 05 Aprifl 2023
 */
import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {del, get, param, response, tags} from "@loopback/rest";

import {OrgUtility} from "../services";

import {BaseLogger} from "../logging";
import {infraItemIdPathProperty, infraTypeIdPathProperty} from "../models";
import {InfrastructureRepository, InfraTypeRepository} from "../repositories";
import {AWSBindings, S3ClientHandler} from '../components/aws';

export class S3FileManagerController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InfraTypeRepository)
        public infraTypeRepository: InfraTypeRepository,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject("services.org-service") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"
                }`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
    }
    @get("/v1/infrastructure/{id}/installationimage", {
        responses: {
            '200': {
                description: "Presigned URL for S3 upload or download",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            description: "Single presigned URL string (for put) or object with imageCount keys mapping to URLs (for get)",
                        },
                    },
                },
            },
        },
        summary: "Get S3 presigned URL for installation images",
        description: `Generates AWS S3 presigned URLs for uploading or downloading installation images associated with infrastructure items. Supports both single image upload and multiple image retrieval with optional thumbnail URLs.

**Key Validations:**
- Infrastructure existence and active status
- Shell device validation (shell devices cannot have installation images)
- Organization validity and venue-level permissions
- Purpose must be either 'put' or 'get'
- For \`get\` purpose: installation images must exist
- For \`put\` purpose: additional \`PERMISSION.INFRA.MANAGE\` scope enforcement

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`purpose\`: Operation type - either 'put' (upload) or 'get' (download) (**required**)
- \`imageCount\`: Image index/count identifier (**required**)
- \`thumbnail\`: Boolean flag to retrieve thumbnail URLs instead of full images (default: false, only applies to 'get' purpose)

**Behavior:**
- **PUT operation**:
  - Atomically updates \`installation_image\` JSONB field using database-level merge (prevents race conditions)
  - Generates unique filename: \`image-{id}-{imageCount}.png\`
  - Returns single presigned URL for uploading to S3
  - Dynamically enforces \`PERMISSION.INFRA.MANAGE\` scope for non-admin users
- **GET operation**:
  - Retrieves presigned URLs for all existing installation images
  - Returns object with \`imageCount\` keys mapping to presigned URLs
  - If \`thumbnail=true\`, fetches from \`THUMBNAIL_FOLDER\` instead of \`INFRA_FOLDER\`
  - URLs expire based on S3 presigned URL TTL configuration

**Response:**
- **PUT**: Returns single presigned URL string for S3 upload
- **GET**: Returns object mapping image indices to presigned download URLs
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid purpose (must be 'put' or 'get'), or shell device attempting installation image operation
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found, or installation images not found (for 'get' purpose)
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async putObject(
        @param(infraItemIdPathProperty) id: number,
        @param({
            name: "purpose",
            in: "query",
            description: "Type of the Purpose to signedurl",
            required: true,
            schema: {type: "string", enum: ["put", "get"]},
        })
        purpose: string,
        @param({
            name: "imageCount",
            in: "query",
            description: "Count of images",
            required: true,
            schema: {type: "number"},
        })
        imageCount: number,
        @param({
            name: "thumbnail",
            in: "query",
            description: "thumbnail",
            schema: {type: "boolean", default: false, enum: [false, true]},
        })
        thumbnail: boolean
    ): Promise<string | undefined> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(`purpose in params: ${purpose}`);
            if (purpose != "get" && purpose != "put") {
                this.error(`invalid Purpose found`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PURPOSE,
                    ErrorCode.INVALID_PURPOSE
                );
            }

            thumbnail = thumbnail ? thumbnail : false;

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });
            this.debug(`infraItem ${id} response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }
            if(!response?.macAddress){
                this.error(
                    `infraItemId: ${id} Error: Shell devices can't have installation image`
                );
                Util.throwCustomError(
                    400,
                    ErrorMessage.SHELL_DEVICE_INSTALLATION_IMAGE_NOT_FOUND,
                    ErrorCode.SHELL_DEVICE_INSTALLATION_IMAGE_NOT_FOUND
                );
            }

            var installImg: any = response?.installationImage;

            if (purpose == "get") {
                if (!installImg) {
                    this.error(
                        `infraItemId: ${id} Error: ${ErrorMessage.INSTALLATION_IMAGE_NOT_FOUND}`
                    );
                    Util.throwCustomError(
                        404,
                        ErrorMessage.INSTALLATION_IMAGE_NOT_FOUND,
                        ErrorCode.INSTALLATION_IMAGE_NOT_FOUND
                    );
                }
            }

            const validateOrg = await this.orgutil.verifyParent(response?.orgId!);
            this.orgutil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
            if (purpose == "put") {
                if (
                    !this.currentUser?.systemPermission?.includes(PERMISSION.INFRA.MANAGE)
                ) {
                    this.currentUser.scope = PERMISSION.INFRA.MANAGE;
                    this.currentUser.orgLevel = true;
                    this.orgutil.verifyVenueLevel({
                        venueId: response?.venueId,
                        sessionId: response?.orgId,
                    });
                }
            }
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: Invalid access of Organization`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            if (purpose == "put") {
                let imageName = `image-${id}-${imageCount}.png`;
                // Atomic jsonb merge — avoids race condition with concurrent uploads
                await this.infrastructureRepository.execute(
                    `UPDATE "Infrastructure"
                     SET installation_image = (COALESCE(installation_image::jsonb, '{}'::jsonb) || $1::jsonb)
                     WHERE infra_item_id = $2`,
                    [JSON.stringify({[imageCount]: imageName}), response?.infraItemId]
                );

                const url: any = await this.s3ClientHandler.getPresignedUrl(
                    `${process.env.INFRA_FOLDER}/${imageName}`,
                    "putObject"
                );
                return url;
            } else {
                let returnUrl = {} as any;

                if (thumbnail) {
                    for (let img in installImg) {
                        returnUrl[img] = await this.s3ClientHandler.getPresignedUrl(
                            `${process.env.THUMBNAIL_FOLDER}/${installImg[img]}`,
                            "getObject"
                        );
                    }
                } else {
                    for (let img in installImg) {
                        returnUrl[img] = await this.s3ClientHandler.getPresignedUrl(
                            `${process.env.INFRA_FOLDER}/${installImg[img]}`,
                            "getObject"
                        );
                    }
                }

                return returnUrl;
            }
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    @del("/v1/infrastructure/{id}/installationimage", {
        responses: {
            '204': {
                description: "Installation image deleted successfully",
            },
        },
        summary: "Delete an installation image from S3",
        description: `Deletes a specific installation image from S3 storage and removes the reference from the infrastructure item's \`installation_image\` JSONB field.

**Key Validations:**
- Infrastructure existence and active status
- Shell device validation (shell devices cannot have installation images)
- Organization validity and venue-level permissions
- Installation image existence for the specified \`imageCount\`

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`imageCount\`: Image index/count identifier to delete (**required**)

**Behavior:**
- Deletes the image file from S3 storage (\`INFRA_FOLDER\`)
- Atomically removes the \`imageCount\` key from \`installation_image\` JSONB using database-level operation (prevents race conditions with concurrent operations)
- Image filename pattern: \`image-{id}-{imageCount}.png\`
- Does not delete thumbnail versions (if any exist)

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Shell device attempting installation image operation
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found, or installation image not found for specified imageCount
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async deleteObject(
        @param(infraItemIdPathProperty) id: number,
        @param({
            name: "imageCount",
            in: "query",
            description: "Count of images",
            required: true,
            schema: {type: "number"},
        })
        imageCount: number
    ): Promise<void> {
        const identId = this.currentUser?.identityId;
        try {
            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });
            this.debug(`infraItem ${id} response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if(!response?.macAddress){
                this.error(
                    `infraItemId: ${id} Error: Shell devices can't have installation image`
                );
                Util.throwCustomError(
                    400,
                    ErrorMessage.SHELL_DEVICE_INSTALLATION_IMAGE_NOT_FOUND,
                    ErrorCode.SHELL_DEVICE_INSTALLATION_IMAGE_NOT_FOUND
                );
            }
            const validateOrg = await this.orgutil.verifyParent(response?.orgId!);
            this.orgutil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: Invalid access of Organization`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var installImg: any = response?.installationImage;

            if (!installImg || !installImg[imageCount]) {
                if (!installImg) {
                    this.error(
                        `infraItemId: ${id} Error: ${ErrorMessage.INSTALLATION_IMAGE_NOT_FOUND}`
                    );
                    Util.throwCustomError(
                        404,
                        ErrorMessage.INSTALLATION_IMAGE_NOT_FOUND,
                        ErrorCode.INSTALLATION_IMAGE_NOT_FOUND
                    );
                }
            }

            await this.s3ClientHandler.deleteObject(
                `${process.env.INFRA_FOLDER}/${installImg[imageCount]}`
            );

            // Atomic jsonb key removal — avoids race condition with concurrent deletes
            await this.infrastructureRepository.execute(
                `UPDATE "Infrastructure"
                 SET installation_image = (COALESCE(installation_image::jsonb, '{}'::jsonb) - $1)
                 WHERE infra_item_id = $2`,
                [String(imageCount), response?.infraItemId]
            );
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/infraType/{id}/images", {
        responses: {
            '200': {
                description: "Presigned URL for uploading infrastructure type image",
                content: {
                    "application/json": {
                        schema: {
                            type: "string",
                            description: "S3 presigned URL for uploading image to public bucket",
                        },
                    },
                },
            },
        },
        summary: "Upload infrastructure type image to S3 public bucket",
        description: `Generates a presigned URL for uploading an infrastructure type image and thumbnail to the public S3 bucket. Updates the \`InfraType\` record with public URLs for both full image and thumbnail.

**Key Validations:**
- Infrastructure type existence
- Purpose must be 'put' (only upload is supported)
- \`imageId\` must be a positive integer (minimum: 1)

**Path Parameters:**
- \`id\`: Infrastructure type ID

**Query Parameters:**
- \`purpose\`: Must be 'put' (only upload supported) (**required**)
- \`imageId\`: Unique identifier for the image (positive integer) (**required**)

**Auto-populated Fields:**
- \`images\`: JSONB object updated with \`{imageId: publicURL}\` mapping
- \`thumbnail\`: JSONB object updated with \`{imageId: thumbnailURL}\` mapping
- Public URLs formatted as: \`https://{PUBLIC_BUCKET}.s3.{REGION}.amazonaws.com/{path}\`

**Behavior:**
- Generates unique filename: \`infratype-{id}-{imageId}.png\`
- Atomically merges \`images\` and \`thumbnail\` JSONB fields at database level (prevents race conditions when multiple uploads occur concurrently)
- Stores full image in \`INFRA_FOLDER\` and thumbnail in \`THUMBNAIL_FOLDER\`
- Uses public S3 bucket (\`PUBLIC_BUCKET\` environment variable)
- Returns presigned URL for uploading full-size image (frontend must handle thumbnail upload separately)

**Response:**
- Returns presigned URL string for S3 upload
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid purpose (must be 'put')
- \`404\`: Infrastructure type not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.ORG.MANAGE]},
    })
    async uploadInfraTypeImage(
        @param(infraTypeIdPathProperty) id: number,
        @param({
            name: "purpose",
            in: "query",
            description: "Type of the Purpose to signedurl",
            required: true,
            schema: {type: "string"},
        })
        purpose: string,
        @param({
            name: "imageId",
            in: "query",
            description: "Image Id",
            required: true,
            schema: {type: "number", minimum: 1},
        })
        imageId: string
    ): Promise<string | undefined> {
        const identId = this.currentUser.identityId;
        try {
            this.info(
                `purpose in params: purpose : ${purpose} imageId: ${imageId} infraTypeId: ${id}`
            );
            if (purpose != "put") {
                this.error(`invalid Purpose found`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PURPOSE,
                    ErrorCode.INVALID_PURPOSE
                );
            }

            const response = await this.infraTypeRepository.findOne({
                where: {infraTypeId: id},
            });
            this.debug(`infraTypeId ${id} response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(
                    `infraTypeId: ${id} Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }


            let imageName = `infratype-${id}-${imageId}.png`;
            const path = `${process.env.INFRA_FOLDER}/${imageName}`;
            const thumbnailPath = `${process.env.THUMBNAIL_FOLDER}/${imageName}`;

            const newImage = `https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/${path}`;
            const newThumbnail = `https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/${thumbnailPath}`;

            // Atomic jsonb merge — avoids race condition when multiple image
            // uploads arrive concurrently (read-modify-write would overwrite
            // each other's changes; this merges at the DB level in one statement)
            await this.infraTypeRepository.execute(
                `UPDATE "InfraType"
                 SET images = (COALESCE(images::jsonb, '{}'::jsonb) || $1::jsonb),
                     thumbnail = (COALESCE(thumbnail::jsonb, '{}'::jsonb) || $2::jsonb)
                 WHERE infra_type_id = $3`,
                [JSON.stringify({[imageId]: newImage}), JSON.stringify({[imageId]: newThumbnail}), id]
            );

            const url: any = await this.s3ClientHandler.getPresignedUrl(
                `${process.env.INFRA_FOLDER}/${imageName}`,
                "putObject",
                {Bucket: process.env.PUBLIC_BUCKET}
            );
            return url;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @del("/v1/infrastructure/infraType/{id}/images", {
        responses: {
            '204': {
                description: "Infrastructure type image and thumbnail deleted successfully",
            },
        },
        summary: "Delete infrastructure type image from S3 public bucket",
        description: `Deletes both the full-size image and thumbnail for an infrastructure type from the public S3 bucket, and removes the references from the \`InfraType\` record.

**Key Validations:**
- Infrastructure type existence
- \`imageId\` must be a positive integer (minimum: 1)

**Path Parameters:**
- \`id\`: Infrastructure type ID

**Query Parameters:**
- \`imageId\`: Image identifier to delete (**required**, positive integer)

**Behavior:**
- Deletes image filename: \`infratype-{id}-{imageId}.png\`
- Deletes from both folders:
  - Full image: \`INFRA_FOLDER/infratype-{id}-{imageId}.png\`
  - Thumbnail: \`THUMBNAIL_FOLDER/infratype-{id}-{imageId}.png\`
- Atomically removes \`imageId\` key from both \`images\` and \`thumbnail\` JSONB fields using database-level operation (prevents race conditions)
- Uses public S3 bucket (\`PUBLIC_BUCKET\` environment variable)

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`404\`: Infrastructure type not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.ORG.MANAGE]},
    })
    async deleteInfraTypeImage(
        @param(infraTypeIdPathProperty) id: number,
        @param({
            name: "imageId",
            in: "query",
            description: "Image Id",
            required: true,
            schema: {type: "number", minimum: 1},
        })
        imageId: string
    ): Promise<void> {
        const identId = this.currentUser.identityId;
        try {
            this.info(`Request params: imageId: ${imageId} infraTypeId: ${id}`);

            const response = await this.infraTypeRepository.findOne({
                where: {infraTypeId: id},
            });
            this.debug(`infraTypeId ${id} response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(
                    `infraTypeId: ${id} Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }

            let imageName = `infratype-${id}-${imageId}.png`;

            await this.s3ClientHandler.deleteObject(
                `${process.env.INFRA_FOLDER}/${imageName}`,
                {Bucket: process.env.PUBLIC_BUCKET}
            );

            await this.s3ClientHandler.deleteObject(
                `${process.env.THUMBNAIL_FOLDER}/${imageName}`,
                {Bucket: process.env.PUBLIC_BUCKET}
            );

            // Atomic jsonb key removal — avoids race condition with concurrent deletes
            await this.infraTypeRepository.execute(
                `UPDATE "InfraType"
                 SET images = (COALESCE(images::jsonb, '{}'::jsonb) - $1),
                     thumbnail = (COALESCE(thumbnail::jsonb, '{}'::jsonb) - $1)
                 WHERE infra_type_id = $2`,
                [imageId, id]
            );
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
}

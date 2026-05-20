/***
 *
 * Controller class for venue import
 * @file venueimport.controller.ts
 * @description create venue import and fetch venue template.
 * @author Abhishek Verma
 * @since 14 Aug 2024
 */

import { inject } from "@loopback/core";
import {
    post,
    param,
    get,
    requestBody,
    response,
    Response,
    RestBindings,
    oas,
    HttpErrors,
    SchemaObject,
    tags,
} from "@loopback/rest";
import {
    orgIdPathProperty,
    Venue,
    venueRequestProperty,
} from "../../models";
import { OrgUtility } from "../../services";

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { BaseLogger } from "../../logging";
import {
    BULK_CATEGORY,
    BULK_OPERATION_STATUS,
    BulkManager,
} from "../../services/bulkManager.service";
import path from "path";
import PromisePool from "@supercharge/promise-pool";
import { OrgCache, CacheBindings, VenueBindings, VenueHandler } from "../../components";
var xl = require("excel4node");
const fs = require("fs");

@tags("APIs")
export class VenueImportController extends BaseLogger {
    constructor(
        @inject("services.bulk-manager") private bulkManager: BulkManager,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
        @inject(VenueBindings.VENUE_HANDLER) private venueHandler: VenueHandler,

        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    private validateFileName(fileName: string) {
        const resolved = path.resolve(process.cwd(), fileName);
        if (resolved.startsWith(process.cwd())) return resolved;
        throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
    }

    // This method handles the actual creation of venues and progress tracking
    async createBulkVenuesWithProgress(
        identId: any,
        bulkActionId: string,
        venues: any,
        orgId: number,
        immediate: boolean = false
    ) {
        const addressCache = new Map<string, { latitude: number; longitude: number; country: string, timeZone: string }>();

        try {
            if (!immediate)
                this.bulkManager.init(identId, bulkActionId, venues.length);
            let completedSoFar = 0;
            let failedSoFar = 0;
            const totalVenues = venues.length;

            const org = await this.orgCache.get(orgId);

            if (!org) {
                this.error(`No organization found with org id ${orgId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                )
            }

            const schedulePermission = this.currentUser.systemPermission?.includes(PERMISSION.SCHEDULE.MANAGE);
            const { results, errors } = await PromisePool.withConcurrency(
                Math.min(20, venues.length)
            )
                .for(venues)
                .process(async (venue: any) => {
                    try {
                        venue.orgId = orgId;
                        venue.vstack = venue.vstack !== undefined ? venue.vstack : false;
                        const createdVenue = await this.venueHandler.createVenue(venue, { org, addressCache,schedulePermission })

                        completedSoFar += 1;
                        if (!immediate)
                            this.bulkManager.onQueue(
                                identId,
                                BULK_CATEGORY.IMPORT,
                                bulkActionId,
                                totalVenues,
                                completedSoFar,
                                failedSoFar,
                                {
                                    venueName: createdVenue.venueName,
                                    addressLine: venue?.venueAddress?.addressLine,
                                    state: createdVenue.state,
                                    reason: createdVenue.reason,
                                    status: BULK_OPERATION_STATUS.CREATED,
                                    message: "Created successfully",
                                }
                            );

                        return { ...createdVenue, error: false };

                    } catch (e) {
                        failedSoFar += 1;
                        if (!immediate)
                            this.bulkManager.onQueue(
                                identId,
                                BULK_CATEGORY.IMPORT,
                                bulkActionId,
                                totalVenues,
                                completedSoFar,
                                failedSoFar,
                                {
                                    venueName: venue.venueName,
                                    addressLine: venue?.venueAddress?.addressLine,
                                    state: venue.state,
                                    status: BULK_OPERATION_STATUS.FAILED,
                                    message: Util.extractErrorMessage(e),
                                    errorCode: 500,
                                }
                            );
                        return {
                            ...venue,
                            error: true,
                            errorMessage: [Util.extractErrorMessage(e)],
                        };
                    }
                });
            return results;
        } catch (e) {
            throw e;
        } finally {
            if (!immediate)
                this.bulkManager.onDequeue(identId, bulkActionId);
            addressCache.clear();
        }
    }


    private getVenueData(orgId: number) {
        return [
            {
                name: "Site Venue 1",
                address: "123 Main St",
                state: 1,
                reason: "",
            },
            {
                name: "Site Venue 2",
                address: "456 Market St",
                state: 2,
                reason: "",
            },
            {
                name: "Site Venue 3",
                address: "879 Venue St",
                state: 3,
                reason: "Intentionally disabled",
            },
        ];
    }

    private getInfoData(orgId: number) {
        return [
            {
                venue_name: "Name of the venue",
                address: "Address Line of the venue",
                state:
                    "The state of the venue (1: Deployment, 2: Design, 3: Disabled, 4: Live).",
                reason: "reason for the specific state",
            },
        ];
    }


    // Venue-Import API
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.MANAGE], checkForVenue: true },
    })
    @post("/organization/{id}/venues-import")
    @response(201, {
        description: "Bulk Import Venues Response",
        content: {
            "application/json": {
                schema: {
                    type: "array",
                    items: {
                        type: "object",
                        properties: {
                            venueName: { type: "string" },
                            orgId: { type: "number" },
                            venueType: { type: "number" },
                            venueAddress: {
                                type: "object",
                                properties: {
                                    addressLine: { type: "string" },
                                    latitude: { type: "number" },
                                    longitude: { type: "number" },
                                },
                            },
                            state: { type: "number" },
                            reason: { type: "string" },
                            error: { type: "boolean" },
                            errorMessage: {
                                type: "array",
                                items: { type: "string" },
                            },
                            venueNotes: { type: "string", default: "notes" },
                            passpoint: {
                                type: 'object',
                                description: 'Passpoint configuration for venue',
                                properties: {
                                    'venue_group': {
                                        type: 'number',
                                        description: 'Venue group identifier',
                                        example: 2,
                                    },
                                    'venue_type': {
                                        type: 'number',
                                        description: 'Venue type identifier',
                                        example: 5,
                                    },
                                },
                            }
                        },
                    },
                },
            },
        },
    })
    async importVenues(
        @param({
            name: "id",
            in: "path",
            description: "Organization Id",
            required: true,
            schema: { type: "number" },
        })
        orgId: number,
        @param({
            name: "uuid",
            in: "query",
            description: "Unique UUID for bulk Import, this only needs when preview is true or immediate is false",
            schema: { type: "string" },
        })
        uuid: string,
        @param({
            name: "preview",
            in: "query",
            description: "Preview of CSV Data",
            required: false,
            schema: { type: "boolean" },
        })
        preview: boolean,
        @param({
            name: "immediate",
            in: "query",
            description: "Set true if need immediate response, default is false, to run in background",
            required: false,
            schema: { type: "boolean", default: false },
        })
        immediate: boolean,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "array",
                        items: {

                            title: "VenueRequestBulkImport",
                            type: "object",
                            additionalProperties: false,
                            required: ["venueName", "venueAddress"],
                            properties: {...Util._objectWithProperties(venueRequestProperty, [
                                "venueName",
                                "venueAddress",
                                "state",
                                "reason",
                                "venueType",
                                "vstack",
                                "venueNotes",
                                "passpoint"
                            ]),
                            "firmwareVersion": {
                                type: "string",
                                description: "Firmware version",
                                example: "1.0.0",
                                pattern : '^[0-9]+(\.[0-9]+)+(-[A-Za-z]+)?$', 
                                maxLength: 10
                            }
                        } as SchemaObject
                        },
                    },
                },
            },
        })
        venues: Venue[]
    ): Promise<any> {
        try {
            const identId = this.currentUser?.identityId;
            immediate = immediate ?? false;
            preview = preview ?? true;
            if (!venues || (Array.isArray(venues) && !venues.length)) {
                this.debug(`Error: ${ErrorMessage.BODY_NOT_SENT}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            if (immediate && venues.length > 10) {
                this.debug('A maximum of 10 venues can be created');
                Util.throwCustomError(
                    400,
                    ErrorMessage.VENUE_CREATION_LIMIT_EXCEEDED,
                    ErrorCode.VENUE_CREATION_LIMIT_EXCEEDED,
                )
            }
            if(venues.length > 100){
                this.debug('A maximum of 100 venues can be imported at a time, received venues count: ' + venues.length);
                Util.throwCustomError(
                    400,
                    ErrorMessage.VENUE_IMPORT_LIMIT_EXCEEDED,
                    ErrorCode.VENUE_CREATION_LIMIT_EXCEEDED,
                )
            }
            if (!immediate && !preview && !uuid) {
                Util.throwCustomError(
                    400,
                    "Required parameter uuid is missing!",
                    "MISSING_REQUIRED_PARAMETER" as any
                );
            }
            await this.orgutil.verifyParent(orgId, true);
            this.orgutil.verifyVenueLevel({ sessionId: orgId });

            if (preview) {
                return venues.map((venue: any) => {
                    const errors: string[] = [];

                  
                    if (venue?.state) {
                        if ((venue?.state == CONSTANT.STATE.VENUE.DISABLED)) {
                            if (!venue?.reason)
                                errors.push("Reason is required when the venue state is Disabled.");
                        } else {
                            delete venue.reason
                        }
                    } else {
                        venue.state = CONSTANT.STATE.VENUE.LIVE;
                    }
                    venue.venueType = 1;
                    return { ...venue, error: errors.length > 0, errorMessage: errors }
                });
            }

            if (immediate) {
                return await this.createBulkVenuesWithProgress(identId, uuid, venues, orgId);
            }
            this.createBulkVenuesWithProgress(identId, uuid, venues, orgId);
            return {
                message: "In Progress",
                status: 201,
            };
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
    })
    @get("/organization/{id}/venues-import-template")
    @oas.response.file()
    async generateCSVTemplate(
        @param(orgIdPathProperty) orgId: number,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ) {
        try {
            this.info(`Params => orgId: ${orgId}`);
            this.info("Creating Template");

            const wb = new xl.Workbook();
            const ws1 = wb.addWorksheet(`Import-Venue-${orgId}`);
            this.info("Worksheet added");

            const fileName = `Import-Venue-${orgId}.xlsx`;

            this.info("Before verifying parent");
            await this.orgutil.verifyParent(orgId, true);
            this.orgutil.verifyVenueLevel({ sessionId: orgId });

            this.info("After verifying parent");

            ws1.column(1).setWidth(20); // Venue Name
            ws1.column(2).setWidth(50); // Venue AddressLine
            ws1.column(3).setWidth(25); // State Name
            ws1.column(4).setWidth(25); // Reason
            ws1.column(5).setWidth(10); // State (Hidden)

            // Adding headers
            ws1.cell(1, 1).string("Venue Name");
            ws1.cell(1, 2).string("Venue AddressLine");
            ws1.cell(1, 3).string("State Name");
            ws1.cell(1, 4).string("Reason");
            ws1.cell(1, 5).string("State"); // Hidden

            // Hide the "State" column
            ws1.column(5).hide();
            
            // data validation for unique venue name
            ws1.addDataValidation({
                type: 'custom',
                allowBlank: false,
                showErrorMessage: true,
                sqref: 'A2:A100',
                formulas: [`=COUNTIF(A$2:A$100,A2)<=1`],
                errorTitle: 'Duplicate Name',
                error: 'This venue name already exists in the list. Please use a unique name',
            });
           



            // Predefined state names and their corresponding integer values
            const stateNames: any = ["Deployment", "Design", "Disabled", "Live"];
            const stateValues = [1, 2, 3, 4];

            // Get venue data
            const venueList = this.getVenueData(orgId);

            venueList.forEach((venue, index) => {
                const row = index + 2;
                ws1.cell(row, 1).string(venue.name);
                ws1.cell(row, 2).string(venue.address);
                ws1.cell(row, 4).string(venue.reason);
                ws1.cell(row, 3).string(stateNames[venue.state - 1]);
                ws1.cell(row, 5).number(venue.state);

                // // Only populate "Reason" if the state is "Disabled"
                // if (venue.state === 3) {
                //   ws1.cell(row, 4).string(venue.reason);
                // } else {
                //   ws1.cell(row, 4).string("");
                // }
            });

            // Add Data Validation for dropdown in the "State Name" column
            ws1.addDataValidation({
                type: "list",
                allowBlank: false,
                prompt: "Choose from dropdown",
                errorTitle: "Invalid Option",
                error: "Select Option from Dropdown",
                showDropDown: true,
                sqref: `C2:C100`,
                formulas: ["Deployment,Design,Disabled,Live"],
            });
            
            for (let row = 2; row <= 100; row++) {
                ws1
                    .cell(row, 5)
                    .formula(
                        `IF(C${row}="Deployment",1,IF(C${row}="Design",2,IF(C${row}="Disabled",3,IF(C${row}="Live",4,""))))`
                    );
                // Formula for the Reason column
                ws1.cell(row, 4).formula(`IF(C${row}="Disabled", "Intentionally Disabled", "")`);
            }

            // Adding additional sheet with column info
            const ws2 = wb.addWorksheet("Column Info");
            ws2.column(1).setWidth(30);
            ws2.column(2).setWidth(120);

            ws2.cell(1, 1).string("Column Name");
            ws2.cell(1, 2).string("Description");

            const colInfoList = this.getInfoData(orgId);
            colInfoList.forEach((venue, index) => {
                ws2.cell(index * 4 + 2, 1).string("Venue Name");
                ws2.cell(index * 4 + 2, 2).string(venue.venue_name);

                ws2.cell(index * 4 + 3, 1).string("Venue AddressLine");
                ws2.cell(index * 4 + 3, 2).string(venue.address);

                ws2.cell(index * 4 + 4, 1).string("State Name");
                ws2.cell(index * 4 + 4, 2).string(venue.state);

                ws2.cell(index * 4 + 5, 1).string("Reason");
                ws2.cell(index * 4 + 5, 2).string(venue.reason);
            });

            // Finalize the workbook and send it in the response
            wb.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(
                        `importVenueListCsv: orgID: ${orgId} ${err.statusCode || err.status || 500
                        } Error: ${JSON.stringify(err)}`
                    );
                } else {
                    const file = this.validateFileName(fileName);
                    this.debug(
                        `importVenueListCsv: orgID: ${orgId} File: ${JSON.stringify(file)}`
                    );

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
                    res.download(file, fileName);
                    setTimeout(
                        () =>
                            fs.unlink(file, (err: any) => {
                                if (err) {
                                    console.log(err);
                                } else {
                                    console.log("File deleted successfully");
                                }
                            }),
                        30000
                    );
                }
            });

            this.info(`importVenueListCsv: orgID: ${orgId} Returning res: ${res}`);
            return res;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }
}

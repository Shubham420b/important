/***
 *
 * Controller class for venue
 * @file venue.controller.ts
 * @description create, update, fetch and delete venue.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { inject } from "@loopback/core";
import { CountSchema, repository } from "@loopback/repository";
import {
    post,
    param,
    get,
    put,
    patch,
    del,
    requestBody,
    response,
    SchemaObject,
    Response,
    RestBindings,
    tags,
} from "@loopback/rest";
import {

    limitProperty,
    offsetProperty,
    orderByProperty,
    orderProperty,
    orgIdQueryProperty,
    searchProperty,
    Venue,
    venueIdPathProperty,
    venueReponseProperty,
    venueRequestProperty,
} from "../../models";
import { ReaderVenueRepository } from "../../repositories";
import {
    OrgUtility,
} from "../../services";

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { BaseLogger } from "../../logging";
import { VenueBindings, VenueHandler, OrgCache, CacheBindings } from "../../components";
import { jobRepository } from "../../repositories/job.repository";
import { job, jobIdPathProperty, jobRequestProperty, jobResponseProperty } from "../../models/job.model";

@tags("APIs")
export class jobController extends BaseLogger {
    constructor(
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @repository(jobRepository)
        public jobRepository: jobRepository,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }
    verifyEntity = async (orgId?: number, venueId?: number, checkResource: boolean=false) => {
        await this.orgutil.verifyParent(orgId!, checkResource);
        this.orgutil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })
        return true;
    }

    
     

    
    
    
    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
    @get("/job/{jobId}/status")
    @response(200, {
        description: "Job model instance",
        content: {
            "application/json": {
                schema: {
                    //  title:'VenueResponse',
                    description: "job response",
                    type: "object",
                    properties: jobResponseProperty,
                },
            },
        },
    })
    async findByJobStatus(
        @param(jobIdPathProperty) id: string
    ): Promise<job | undefined | null> {
        try {
            const jobDetails = await this.jobRepository.findOne({
                where: { jobId: id },
            });
            if (!jobDetails) {
                this.debug(`No job Found with job id: ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.JOB_NOT_FOUND,
                    ErrorCode.JOB_NOT_FOUND
                )
            }
            // Remove results when status === 'in_progress'
            const jobResponse:any = { ...jobDetails };
            if (jobResponse.status === "in_progress") {
                 delete jobResponse.result;
            }
            return jobResponse;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e)
        }
    }
    
}

/***
 *
 * Controller class for parent venue
 * @file parentvenue.controller.ts
 * @description get its parent venue.
 * @author Ajay Kumawat
 * @since 04 March 2023
 */

import { inject } from "@loopback/core";
import { repository } from "@loopback/repository";
import {
    param,
    get,
    response,
    tags
} from "@loopback/rest";
import {
    venueIdPathProperty,
    venueReponseProperty,
} from "../../models";
import { ReaderVenueRepository } from "../../repositories";
import {
    OrgUtility,
} from "../../services";

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { BaseLogger } from "../../logging";
import { AWSBindings,S3ClientHandler } from "../../components";

@tags("APIs")
export class ParentVenueController extends BaseLogger {
    constructor(
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @inject(AWSBindings.S3_HANDLER)
        protected floor:S3ClientHandler,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
    })
    @get("/venues/{id}/parent")
    @response(200, {
        description: "Parent of Venue",
        content: {
            "application/json": {
                schema: {
                    title: "parentVenue",

                    type: "object",
                    properties: {
                        ...Util._objectWithProperties(venueReponseProperty, [
                            "venueId",
                            "venueName",
                        ]),
                        parentVenue: {
                            type: "object",
                            properties: Util._objectWithProperties(venueReponseProperty, [
                                "venueId",
                                "venueName",
                            ]),
                        },
                    },
                },
            },
        },
    })
    async findParentById(
        @param(venueIdPathProperty) id: number
    ): Promise<any> {
        try {
            const currentVenue = await this.readerVenueRepository.findOne({
                where: { venueId: id },
            });
            if (!currentVenue) {
                this.error(`Error: No venue:${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            this.orgutil.verifyVenueLevel({venueId: id, sessionId: currentVenue.orgId})
            await this.orgutil.verifyParent(
                currentVenue ? (currentVenue.orgId ? currentVenue.orgId : -1) : -1
            );
            const venueparent = await this.readerVenueRepository.execute(`
                WITH RECURSIVE cte
                    AS
                    (
                        SELECT  venue_id,parent_venue_id,name,level
                        FROM    "Venue" t1
                        WHERE   venue_id = ${id} and is_active = true
                        UNION ALL
                        SELECT  t2.venue_id,t2.parent_venue_id,t2.name,t2.level
                        from "Venue" AS t2
                                JOIN cte AS m ON m.parent_venue_id = t2.venue_id and t2.is_active = true
                    )
                    select venue_id as "venueId", name as "venueName" from cte where venue_id != ${id} order by level asc`)
            if(!venueparent?.length){
                return {};
            }
            return venueparent.reduce((acc: any, it: any) => {
                it.parentVenue = acc;
                return it;
            },{})
        } catch (e) {
            this.error(`Error `,e);
            Util.throwInternalError(e);
        }
    }
}

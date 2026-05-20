/***
 *
 * Export controllers
 * @file discrepancies.controller.ts
 * @description To access discrepancies api.
 * @author Ajay Kumawat
 * @since 06 Feb 2023
 */

import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    get,
    param,
    post,
    requestBody,
    response,
    Response,
    RestBindings,
    SchemaObject,
} from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import {BaseLogger} from "../logging";
import {
    infraItemIdProperty,
    organizationRequestProperty,
    organizationResponseProperty,
    orgIdProperty,
    venueIdProperty,
    venueProperty,
} from "../models";
import {
    InfrastructureRepository,
    OrganizationRepository,
    VenueRepository,
} from "../repositories";

import {attachAccessPointObj} from '../constants';
import {APIClientBindings, APIClient} from '../components/api-client';
import {CacheBindings, InfraModelCache} from '../components/cache';
import {CGWBindings} from '../components/cgw';
import {EntityBindings, EntityHandler} from '../components/entity';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';

export class DiscrepanciesController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository)
        private organizationRepository: OrganizationRepository,
        @repository(VenueRepository)
        private venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @inject(RestBindings.Http.RESPONSE)
        protected response: Response,
        @inject(APIClientBindings.CLIENT)
        private apiClinet: APIClient,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        private infraModelCache: InfraModelCache,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,

    ) {
        super({
            method: currentUser.method,
            identifier: currentUser?.identityId || "InfraDiscrepancies",
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
    }
    toArray(data: string) {
        if (!data || typeof data != "string") {
            return [];
        }
        const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
        if (format.test(data)) {
            this.error(`Invalid data: ${data}. data should be comma seperated`);
            return [];
        }
        var tmp_data: any = data.split(",");
        if (
            !tmp_data ||
            !Array.isArray(tmp_data) ||
            (Array.isArray(tmp_data) && !tmp_data.length)
        ) {
            this.error(`Error: No data for operation`);
            return [];
        } else {
            tmp_data = tmp_data
                .filter((item: any) => Util.isNumeric(item))
                .map((item: any) => Number(item));
            return Array.from(new Set(tmp_data));
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: {scopes: ["discrepancies"]},
    })
    @post("/v1/infraDiscrepancies", {
        responses: {
            '201': {
                description: "Infrastructure discrepancies processed successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfraDiscrepanciesResponse",
                            description: "Infra Discrepancies Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                org: {
                                    type: "object",
                                    properties: {
                                        added: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                //  additionalProperties: true,
                                                //required: ['orgId', 'tipEntityId', 'orgDisplayName'],
                                                properties: Util._objectWithProperties(
                                                    organizationResponseProperty,
                                                    ["orgId", "tipEntityId", "orgDisplayName"]
                                                ) as SchemaObject,
                                            },
                                        },
                                        removed: {
                                            type: "array",
                                            items: orgIdProperty as SchemaObject,
                                        },
                                    },
                                },

                                venue: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        added: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                //   additionalProperties: false,
                                                //   required: ['orgId', 'tipVenueId', 'venueName', 'venueId'],
                                                properties: Util._objectWithProperties(venueProperty, [
                                                    "orgId",
                                                    "tipVenueId",
                                                    "venueName",
                                                    "venueId",
                                                    "siteId",
                                                    "venueType"
                                                ]) as SchemaObject,
                                            },
                                        },
                                        removed: {
                                            type: "array",
                                            items: venueIdProperty as SchemaObject,
                                        },
                                    },
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Synchronize organization and venue discrepancies",
        description: `Processes infrastructure discrepancies by synchronizing organizations and venues between external systems and the local database. Validates changes with the organization service and publishes events to Kafka topics for downstream processing.

**Key Validations:**
- Request body must be non-empty and properly structured
- Validates organization changes with external organization service
- Validates venue changes with external organization service
- Deduplicates entries within each operation category (added/changed/removed)
- Filters operations based on validation service approval


**Request Body Structure:**

**Organization Operations:**
- \`org.added\` - New organizations to create
  - **Required fields**: \`orgId\`, \`tipEntityId\`, \`orgDisplayName\`, \`orgTypeId\`, \`parentOrgId\`, \`topMspId\`, \`parentPath\`, \`level\`, \`capabilities\`
- \`org.changed\` - Existing organizations to update
  - **Required fields**: \`orgId\`
  - **Optional fields**: \`orgDisplayName\`, \`isActive\`, \`capabilities\`
- \`org.removed\` - Organization IDs to delete (array of integers)

**Venue Operations:**
- \`venue.added\` - New venues to create
  - **Required fields**: \`orgId\`, \`venueName\`, \`venueId\`, \`siteId\`, \`venueType\`, \`timeZone\`, \`venueAddress\`, \`radiusLocation\`, \`vstack\`, \`parentPath\`
- \`venue.changed\` - Existing venues to update
  - **Required fields**: \`venueId\`
  - **Optional fields**: \`isActive\`, \`venueName\`, \`venueAddress\`, \`radiusLocation\`, \`timeZone\`
- \`venue.removed\` - Venue IDs to delete (array of integers)

**Behavior:**
- **Deduplication**: Automatically removes duplicate entries from all operation arrays
- **Validation**: Calls organization service to validate which adds/removes are permitted
- **Sorting**: Processes organizations by level (descending) and venues by type (descending)
- **Kafka Events**: Publishes create/update/delete events to \`KAFKA.TOPIC.ORG_TOPIC\` and \`KAFKA.TOPIC.VENUE_TOPIC\`
- **Session Cleanup**: Sends session deletion events for removed orgs/venues to \`KAFKA.TOPIC.SESSION\`
- **Partition Keys**: Uses \`topMspId\` for org events and \`siteId\`/\`venueId\` for venue events
- **Venue Deletion**: Enriches venue deletion payloads with VWH info (vwhVenueId, vwhOrgId, parentPath)

**Response:**
Returns processed results showing what was actually added, removed, and changed:
- \`org.added\`: Array of created organizations
- \`org.removed\`: Array of deleted organization IDs
- \`org.changed\`: Array of updated organizations
- \`venue.added\`: Array of created venues
- \`venue.removed\`: Array of deleted venue IDs
- \`venue.changed\`: Array of updated venues

**Error Responses:**
- **400**: Request body not sent or empty
- **500**: Organization service error, venue service error, or internal processing error`,
    })
    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "InfraDiscrepanciesRequest",
                        type: "object",
                        additionalProperties: false,
                        properties: {
                            org: {
                                type: "object",
                                additionalProperties: false,
                                properties: {
                                    added: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["orgId", "tipEntityId", "orgDisplayName", "orgTypeId", "parentOrgId", "topMspId", "parentPath", "level", "capabilities"],
                                            properties: Util._objectWithProperties(
                                                organizationRequestProperty,
                                                [
                                                    "orgId",
                                                    "tipEntityId",
                                                    "orgDisplayName",
                                                    "orgTypeId",
                                                    "parentOrgId",
                                                    "topMspId",
                                                    "parentPath",
                                                    "level",
                                                    "capabilities"
                                                ]
                                            ) as SchemaObject,
                                        },
                                    },
                                    changed: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["orgId"],
                                            properties: Util._objectWithProperties(
                                                organizationRequestProperty,
                                                ["orgId", "orgDisplayName", "isActive", "capabilities"]
                                            ) as SchemaObject,
                                        },
                                    },
                                    removed: {
                                        type: "array",
                                        items: orgIdProperty as SchemaObject,
                                    },
                                },
                            },
                            venue: {
                                type: "object",
                                additionalProperties: false,
                                properties: {
                                    added: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["orgId", "venueName", "venueId", "siteId", "venueType", "timeZone", "venueAddress", "radiusLocation", "vstack", "parentPath"],
                                            properties: Util._objectWithProperties(venueProperty, [
                                                "orgId", "tipVenueId", "venueName", "venueId", "siteId", "venueType", "parentVenueId", "timeZone", "venueAddress", "radiusLocation", "vstack", "parentPath",
                                            ]) as SchemaObject,
                                        },
                                    },
                                    changed: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["venueId"],
                                            properties: Util._objectWithProperties(venueProperty, [
                                                "venueId",
                                                "isActive",
                                                "venueName", "venueAddress", "radiusLocation", "timeZone"
                                            ]) as SchemaObject,
                                        },
                                    },
                                    removed: {
                                        type: "array",
                                        items: venueIdProperty as SchemaObject,
                                    },
                                },
                            },
                        },
                    },
                },
            },
        })
        data: any
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: ${JSON.stringify(data)}`);

            if (!data || !Object.keys(data).length) {
                this.error(`Error: No body sent`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            var addOrgData: any[] = [];
            var removeOrgData: any[] = [];
            var changeOrgData: any[] = [];
            if (
                !data?.org?.added ||
                !Array.isArray(data?.org?.added) ||
                (Array.isArray(data?.org?.added) && !data?.org?.added.length)
            ) {
                this.info(`No org data for add operation`);
            } else {
                addOrgData = data?.org?.added;
                var nMap = new Map();
                addOrgData.map((item: any) => {
                    nMap.set(item.orgId, item);
                });
                addOrgData = [...nMap.values()];
            }
            if (
                !data?.org?.changed ||
                !Array.isArray(data?.org?.changed) ||
                (Array.isArray(data?.org?.changed) && !data?.org?.changed.length)
            ) {
                this.info(`No org data for change operation`);
            } else {
                changeOrgData = data?.org?.changed;
                var nMap = new Map();
                changeOrgData.map((item: any) => {
                    nMap.set(item.orgId, item);
                });
                changeOrgData = [...nMap.values()];
            }
            if (
                !data?.org?.removed ||
                !Array.isArray(data?.org?.removed) ||
                (Array.isArray(data?.org?.removed) && !data?.org?.removed.length)
            ) {
                this.info(`No org data for remove operation`);
            } else {
                removeOrgData = Array.from(new Set(data?.org?.removed));
            }

            var addVenueData: any[] = [];
            var removeVenueData: any[] = [];
            var changeVenueData: any[] = [];
            if (
                !data?.venue?.added ||
                !Array.isArray(data?.venue?.added) ||
                (Array.isArray(data?.venue?.added) && !data?.venue?.added.length)
            ) {
                this.info(`No venue data for add operation`);
            } else {
                addVenueData = data?.venue?.added;
                var nMap = new Map();
                addVenueData.map((item: any) => {
                    nMap.set(item.venueId, item);
                });
                addVenueData = [...nMap.values()];
            }
            if (
                !data?.venue?.changed ||
                !Array.isArray(data?.venue?.changed) ||
                (Array.isArray(data?.venue?.changed) && !data?.venue?.changed.length)
            ) {
                this.info(`No venue data for change operation`);
            } else {
                changeVenueData = data?.venue?.changed;
                var nMap = new Map();
                changeVenueData.map((item: any) => {
                    nMap.set(item.venueId, item);
                });
                changeVenueData = [...nMap.values()];
            }
            if (
                !data?.venue?.removed ||
                !Array.isArray(data?.venue?.removed) ||
                (Array.isArray(data?.venue?.removed) && !data?.venue?.removed.length)
            ) {
                this.info(`No venue data for remove operation`);
            } else {
                removeVenueData = Array.from(new Set(data?.venue?.removed));
            }
            const addOrgIds = Array.from(
                new Set([
                    ...addOrgData.map((item: any) => item?.orgId),
                    ...changeOrgData.map((item: any) => item?.orgId),
                ])
            );
            const addVenueIds = Array.from(
                new Set([
                    ...addVenueData.map((item: any) => item?.venueId),
                    ...changeVenueData.map((item: any) => item?.venueId),
                ])
            );

            const parallelTask = await Promise.all([
                this.apiClinet.interMicroServiceCall(
                    {
                        method: "GET",
                        url: `${process.env.ORG_URL}/orgDiscrepancies?add=${addOrgIds.join()}&remove=${removeOrgData.join()}`,
                    }
                ),
                this.apiClinet.interMicroServiceCall(
                    {
                        method: "GET",
                        url: `${process.env.ORG_URL}/venueDiscrepancies?add=${addVenueIds.join()}&remove=${removeVenueData.join()}`,
                    }
                ),
            ]);
            const resOrg = parallelTask[0];
            const resVenue = parallelTask[1];
            if (resOrg.error) {
                this.error(`infraDiscrepancies: Org Error: `, resOrg.error);
            } else {
                this.info(`infraDiscrepancies: for Org response: ${JSON.stringify(resOrg.data)}`);
                removeOrgData = resOrg.data?.remove || [];
                addOrgData = addOrgData.filter((item: any) =>
                    resOrg.data?.add.includes(item?.orgId)
                );
                if (Array.isArray(addOrgData) && addOrgData.length) {
                    addOrgData.sort((a: any, b: any) => b.level - a.level);
                    for (const org of addOrgData) {
                        if (org.displayName) {
                            org.orgDisplayName = org.displayName;
                        }
                        const kafkaPartitionKey = org.topMspId + '';
                        await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                            "System",
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.CREATE_ORG,
                                        data: org
                                    }
                                })
                            }])
                    }
                }
                changeOrgData = changeOrgData.filter((item: any) =>
                    resOrg.data?.add.includes(item?.orgId)
                );
                if (Array.isArray(changeOrgData) && changeOrgData.length) {
                    for (const org of changeOrgData) {
                        if (org.displayName) {
                            org.orgDisplayName = org.displayName;
                        }
                        await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                            "System",
                            [{
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.UPDATE_ORG,
                                        data: org
                                    }
                                })
                            }])
                    }
                }
                if (Array.isArray(removeOrgData) && removeOrgData.length) {
                    const _removeOrgData: any = await this.organizationRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", parent_path as "parentPath", top_msp_id as "topMspId" from "Organization" where org_id = any ($1) order by level desc`, [removeOrgData])
                    if (_removeOrgData.length) {
                        for (const org of _removeOrgData) {
                            const kafkaPartitionKey = org.topMspId + '';
                            await this.producer.send(KAFKA.TOPIC.ORG_TOPIC,
                                "System",
                                [{
                                    key: kafkaPartitionKey,
                                    value: JSON.stringify({
                                        id: "System",
                                        message: {
                                            category: KAFKA.CATEGORY.DELETE_ORG,
                                            data: org
                                        }
                                    })
                                }])
                            await this.producer.send(KAFKA.TOPIC.SESSION,
                                "System",
                                [{
                                    key: kafkaPartitionKey,
                                    value: JSON.stringify({
                                        id: "System",
                                        message: {
                                            category: KAFKA.CATEGORY.DEL_ON_ORG_SESSION,
                                            data: {orgId: org?.orgId},
                                        },
                                    })
                                }]
                            );
                        }
                    }

                }
            }
            if (resVenue.error) {
                this.error(`infraDiscrepancies: Venue Error: `, resVenue.error);
            } else {


                this.info(
                    `infraDiscrepancies: for Venue response: ${JSON.stringify(
                        resVenue.data
                    )}`
                );
                removeVenueData = resVenue.data?.remove || [];
                var removeVenueVWH = resVenue.data?.removeVenueVWH || {};
                addVenueData = addVenueData.filter((item: any) =>
                    resVenue.data?.add.includes(item?.venueId)
                );
                if (Array.isArray(addVenueData) && addVenueData.length) {
                    addVenueData.sort((a: any, b: any) => b.venueType - a.venueType);
                    for (const ven of addVenueData) {

                        const kafkaPartitionKey = ven.siteId + '';
                        await this.producer.send(KAFKA.TOPIC.VENUE_TOPIC,
                            "System",
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.CREATE_VENUE,
                                        data: ven
                                    }
                                })
                            }])
                    }
                }
                changeVenueData = changeVenueData.filter((item: any) =>
                    resVenue.data?.add.includes(item?.venueId)
                );
                if (Array.isArray(changeVenueData) && changeVenueData.length) {
                    for (const ven of changeVenueData) {

                        const kafkaPartitionKey = ven.venueId + '';
                        await this.producer.send(KAFKA.TOPIC.VENUE_TOPIC,
                            "System",
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.UPDATE_VENUE,
                                        data: ven
                                    }
                                })
                            }])
                    }
                }
                if (Array.isArray(removeVenueData) && removeVenueData.length) {
                    for (let k =0; k < removeVenueData.length; k++) {
                        const ven = removeVenueData[k];

                        const venueInfo = await this.venueRepository.findOne({where: {venueId: ven}, fields: ['orgId', 'parentVenueId', 'orgId',]});
                        const kafkaPartitionKey = ven + '';
                        let payload = {} as any;
                        if (removeVenueVWH[ven] != undefined) {
                            payload = {
                                ...venueInfo,
                                venueId: ven,
                                vwhVenueId: removeVenueVWH[ven]["vwhVenueId"],
                                vwhOrgId: removeVenueVWH[ven]["vwhOrgId"],
                                parentPath: removeVenueVWH[ven]["parentPath"] || [],

                            };
                        } else {
                            payload = {
                                ...venueInfo,
                                venueId: ven,
                                parentPath: [],
                            };
                        }
                        await this.producer.send(KAFKA.TOPIC.VENUE_TOPIC,
                            "System",
                            [{
                                key: kafkaPartitionKey,
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.DELETE_VENUE,
                                        data: payload
                                    }
                                })
                            }])
                        this.producer.send(KAFKA.TOPIC.SESSION,
                            "System",
                            [{
                                value: JSON.stringify({
                                    id: "System",
                                    message: {
                                        category: KAFKA.CATEGORY.DEL_ON_VENUE_SESSION,
                                        data: {
                                            venueId: ven,
                                            orgId: venueInfo?.orgId,
                                        }
                                    }
                                })
                            }])
                    }
                }
            }
            if (resOrg.error || resVenue.error) {
                if (resOrg.error) {
                    throw Util.getOrgError(resOrg.error);
                }
                if (resVenue.error) {
                    throw Util.getVenueError(resVenue.error);
                }
            }
            return {
                org: {
                    added: addOrgData,
                    removed: removeOrgData,
                    changed: changeOrgData,
                },
                venue: {
                    added: addVenueData,
                    removed: removeVenueData,
                    changed: changeVenueData,
                },
            };
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: {scopes: ["discrepancies"]},
    })
    @get("/v1/infraDiscrepancies", {
        responses: {
            '201': {
                description: "Infrastructure discrepancy validation completed successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfraDiscrepanciesResponse",
                            description: "Infra Discrepancies Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                add: {
                                    type: "array",
                                    items: infraItemIdProperty as SchemaObject,
                                },
                                remove: {
                                    type: "array",
                                    items: infraItemIdProperty as SchemaObject,
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Validate infrastructure items for add/remove operations",
        description: `Validates which infrastructure items can be added or removed based on their current active status in the database. Used by external services to determine which infrastructure operations are permitted.

**Key Validations:**
- **Add validation**: Checks if infrastructure items already exist and are active
- **Remove validation**: Checks if infrastructure items exist and are inactive, or don't exist at all
- Input parameters must be comma-separated numeric values
- Filters out invalid formats and non-numeric values
- Deduplicates input IDs automatically


**Query Parameters:**
- \`add\` (optional): Comma-separated list of infrastructure item IDs to validate for addition
  - **Format**: \`123,456,789\` (numeric IDs only)
  - Returns only IDs that exist in database and have \`is_active = true\`
- \`remove\` (optional): Comma-separated list of infrastructure item IDs to validate for removal
  - **Format**: \`123,456,789\` (numeric IDs only)
  - Returns IDs that are inactive (\`is_active = false\`) or don't exist in database

**Input Validation:**
- Rejects special characters: \`!@#$%^&*()_+-=[]{};\':"/.<>?\`
- Filters non-numeric values from comma-separated list
- Empty or invalid inputs result in empty arrays

**Response:**
- \`add\`: Array of infrastructure item IDs that can be added (already exist and active)
- \`remove\`: Array of infrastructure item IDs that can be removed (inactive or non-existent)

**Behavior:**
- Executes direct SQL queries for performance
- Uses \`array_agg\` to collect matching infrastructure IDs
- For removals, includes both inactive items and items not found in database
- Returns empty arrays if no valid items found

**Error Responses:**
- **500**: Database query error or internal processing error`,
    })
    async find(
        @param.query.string("add") add: string,
        @param.query.string("remove") remove: string
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: add: ${JSON.stringify(add)}`);
            this.info(`recevied data: remove: ${JSON.stringify(remove)}`);

            var add_infra: any = this.toArray(add);
            if (
                !add_infra ||
                !Array.isArray(add_infra) ||
                (Array.isArray(add_infra) && !add_infra.length)
            ) {
                this.error(`Error: No data for add operation`);
            } else {
                const addPlaceholders = add_infra.map((_: any, i: number) => `$${i + 1}`).join(',');
                const cnt = await this.organizationRepository.execute(
                    `select array_agg(infra_item_id) from Public."Infrastructure" where infra_item_id IN(${addPlaceholders}) and is_active = true`,
                    add_infra
                );
                add_infra = cnt[0]?.array_agg || [];
            }
            var remove_infra: any = this.toArray(remove);
            if (
                !remove_infra ||
                !Array.isArray(remove_infra) ||
                (Array.isArray(remove_infra) && !remove_infra.length)
            ) {
                this.error(`Error: No data for remove operation`);
            } else {
                const removePlaceholders = remove_infra.map((_: any, i: number) => `$${i + 1}`).join(',');
                const cnt = await this.organizationRepository.execute(
                    `select array_agg(infra_item_id) from Public."Infrastructure" where infra_item_id IN(${removePlaceholders}) and is_active = false`,
                    remove_infra
                );
                const cnt1 = await this.organizationRepository.execute(
                    `select array_agg(infra_item_id) from Public."Infrastructure" where infra_item_id IN(${removePlaceholders})`,
                    remove_infra
                );
                const temp1 = Array.from(remove_infra);
                remove_infra = cnt[0]?.array_agg || [];
                const temp = cnt1[0]?.array_agg || [];
                let s = new Set(temp);
                temp1.map((item: any) => {
                    if (!s.has(item)) {
                        remove_infra.push(item);
                    }
                });
                remove_infra = Array.from(new Set(remove_infra));
            }
            return {add: add_infra, remove: remove_infra};
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }
}

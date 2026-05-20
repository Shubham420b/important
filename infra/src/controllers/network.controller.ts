import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    del,
    get,
    getModelSchemaRef,
    param,
    patch,
    post,
    put,
    requestBody,
    response,
    Response,
    RestBindings,
    SchemaObject,
    tags
} from "@loopback/rest";
import _, {isEqual} from "lodash";
import {ACCESS_NETWORK_SERVICE_TYPES, BUILT_NETWORK_TYPES, CATEGORY_AP, NUMBER_OF_SSID, OPERATION_NETWORK, orgVenueStructure, STATUS_DEMO, WIRELESS_NETWORK_TYPES_NAME_MAPPING} from "../constants";
import {BaseLogger} from '../logging';
import {
    childrenQueryProperty,
    infraItemIdPathProperty,
    limitProperty,
    offsetProperty,
    orderProperty,
    orgIdQueryProperty,
    venueIdFilter,
    venueIdPathProperty
} from "../models";
import {
    InfrastructureRepository,
    OrganizationRepository,
    VenueNetworkPortMappingRepository,
    VenueRepository,
    WiredPortNetworkMappingRepository,
    WiredPortsRepository
} from "../repositories";
import {NetworkFlatGrid} from '../services/datagrid/network/network-flat';
import {NetworkRepository, ReaderNetworkRepository} from '../repositories/network.repository';
import {NetworkTypeRepository} from '../repositories/network-type.repository';
import {AttachedNetworkRepository} from '../repositories/attached-network.repository';
import {InfraNetworkRepository} from '../repositories/infra-network.repository';
import {ProfileRepository} from '../repositories/profile.repository';
import {OrgUtility} from '../services';
import {configurationPatchProperty, Network, networkIdPathProperty, networkIdQueryProperty, networkProperty, networkQuickFilterProperty, networkV2PatchProperty, networkV2Property, networkVenueColumnProperty, orderByProperty, searchNetworkProperty} from '../models/network';
import {bandTypeQueryProperty, networkTypeQueryProperty} from '../models/network-type';
import {CacheBindings, InfraModelCache} from '../components/cache';
import {UtilBindings, NetworkUtil, InfraProcessUtil, CloudEventUtil, ConfigUtil, MpskResult} from '../components/util';
import {KafkaBindings, KafkaProducerHandler} from '../components';
import PromisePool from '@supercharge/promise-pool';

export class NetworkController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(ReaderNetworkRepository)
        public readerNetworkRepository: ReaderNetworkRepository,
        @repository(NetworkTypeRepository)
        public networkTypeRepository: NetworkTypeRepository,
        @repository(AttachedNetworkRepository)
        public attachedNetworkRepository: AttachedNetworkRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(WiredPortNetworkMappingRepository)
        public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
        @repository(VenueNetworkPortMappingRepository)
        public venueNetworkPortMappingRepository: VenueNetworkPortMappingRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject("services.network-flat-grid") private networkFlatGrid: NetworkFlatGrid,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || 'unknown'}`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser
        })
    }

    @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.NETWORK.MANAGE]}
    })
    @get('/v1/network/passphrase/random')
    @tags("APIs")
    @response(200, {
        description: 'Returns a human-readable passphrase suggestion',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        suggestion: {type: 'string'}
                    }
                }
            }
        }
    })
    async generateRandomPassphrase(
        @param(networkIdQueryProperty) id: number,
        @param(orgIdQueryProperty) orgId: number)
        : Promise<{ suggestion: string }> {
            try {
                this.info(`Generating random passphrase suggestion`);

                if(id){
                    // Verify network exists and user has access
                    const nwRes: any = await this.networkRepository.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true`, [id]);
                    if (!nwRes || nwRes.length === 0) {
                        this.error(`generateRandomPassphrase: Network ID: ${id} not found or inactive`);
                        Util.throwCustomError(
                        404,
                        ErrorMessage.NETWORK_NOT_FOUND,
                        ErrorCode.NETWORK_NOT_FOUND,
                            )
                        }
                    }

                await this.orgUtil.verifyParent(orgId);

                // Word list for passphrase generation
                const words = [
                        'Dream', 'Hope', 'Light', 'Peace', 'Trust', 'Joy', 'Love', 'Faith',
                        'Brave', 'Calm', 'Strong', 'Wise', 'Swift', 'Clear', 'Bright', 'Bold',
                        'Mountain', 'River', 'Ocean', 'Forest', 'Meadow', 'Valley', 'Canyon', 'Desert',
                        'Eagle', 'Wolf', 'Bear', 'Fox', 'Hawk', 'Owl', 'Lion', 'Tiger',
                        'Thunder', 'Lightning', 'Storm', 'Wind', 'Rain', 'Snow', 'Cloud', 'Sun',
                        'Ruby', 'Pearl', 'Diamond', 'Emerald', 'Sapphire', 'Crystal', 'Silver', 'Golden',
                        'Phoenix', 'Dragon', 'Unicorn', 'Griffin', 'Knight', 'Wizard', 'Sage', 'Hero',
                        'North', 'South', 'East', 'West', 'Star', 'Moon', 'Sky', 'Dawn',
                        'Harvest', 'Spring', 'Summer', 'Autumn', 'Winter', 'Season', 'Garden', 'Blossom',
                        'Victory', 'Journey', 'Quest', 'Glory', 'Honor', 'Legend', 'Spirit', 'Soul',
                        'Farmers', 'Builders', 'Makers', 'Traders', 'Seekers', 'Keepers', 'Guardians', 'Warriors',
                        'Succeed', 'Achieve', 'Prosper', 'Flourish', 'Thrive', 'Excel', 'Conquer', 'Triumph'
                    ];

                let suggestion = '';
                let attempts = 0;
                const maxAttempts = 100; // Prevent infinite loop
                let isUnique = false;

                // Keep generating until we find a unique passphrase
                while (!isUnique && attempts < maxAttempts) {
                    attempts++;

                    // Generate random numbers (2 digits each)
                    const firstNumber = Math.floor(Math.random() * 90) + 10; // 10-99
                    const lastNumber = Math.floor(Math.random() * 90) + 10; // 10-99

                    // Select 3 random words
                    const selectedWords: string[] = [];
                    const usedIndices = new Set<number>();

                    while (selectedWords.length < 3) {
                        const randomIndex = Math.floor(Math.random() * words.length);
                        if (!usedIndices.has(randomIndex)) {
                            usedIndices.add(randomIndex);
                            selectedWords.push(words[randomIndex]);
                            }
                        }

                    // Create passphrase in format ::XX.Word1.Word2.Word3.YY::
                    suggestion = `::${firstNumber}.${selectedWords.join('.')}.${lastNumber}::`;

                    // Check if this passphrase already exists in the database

                    if(id){
                        const checkQuery = `
                            SELECT COUNT(*)
                            FROM public."Network"
                            WHERE network_id = $1
                            AND EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(configuration::jsonb->'wireless'->'passphrases') elem
                            WHERE elem->>'password' = $2);
                            `;

                        const existingPassphrase: any = await this.networkRepository.execute(checkQuery, [id,suggestion]);
                        const count = parseInt(existingPassphrase[0]?.count || '0');

                        if (count === 0) {
                            isUnique = true;
                            this.info(`Generated unique passphrase suggestion: ${suggestion} (attempts: ${attempts})`);
                        } else {
                            this.info(`Passphrase ${suggestion} already exists, generating new one... (attempt ${attempts})`);
                            }
                        }
                    }

                    isUnique = true;
                    this.info(`Generated unique passphrase suggestion: ${suggestion} (attempts: ${attempts})`);

                    if (!isUnique) {
                        this.warn(`Could not generate unique passphrase after ${maxAttempts} attempts`);
                        Util.throwCustomError(
                            500,
                            'Unable to generate a unique passphrase. Please try again.',
                            ErrorCode.PASSPHRASE_GENERATION_FAILED,
                        );
                    }

                    return { suggestion };

                } catch (error: any) {
                    this.error(`generateRandomPassphrase: Error: `, error);
                    throw Util.throwInternalError(error);
                }
            }

    @post("/v1/network", {
        responses: {
            '201': {
                description: "Network model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkResponse",
                            description: "Network Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkProperty, [
                                    "venueId",
                                    "venueIdDelete",
                                    "venueCount",
                                    "infrastructureCount",
                                    "infrastructures",
                                    "infrastructureIdDelete"
                                ]),
                                notValidVenues: {
                                    type: "array",
                                    items: {
                                        type: "string",
                                    },
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Create a new network (V1 Legacy)",
        description: `Creates a new network and attaches it to venues and/or infrastructure items. This endpoint validates venues and infrastructure against SSID limits and assigns the network accordingly.

**Key Validations:**
- Network name uniqueness within organization
- Maximum SSID limit per venue (${NUMBER_OF_SSID})
- Maximum network attachments per infrastructure
- Organization validity and user permissions
- Passpoint capability validation if passpoint is enabled
- Configuration schema validation

**Auto-populated Fields:**
- \`domainIdentifier\`: Automatically generated if not provided
- \`roamingOKC\`: Generated for Enterprise/MPSK AAA networks (networkTypeId 3 or 4)

**Required Fields:**
- \`networkName\`: Name of the network
- \`networkTypeId\`: Network type identifier (1: Open, 2: PSK, 3: Enterprise AAA, 4: MPSK AAA, 5: MPSK Local, 6: Passpoint)
- \`configuration\`: Network configuration object
- \`venueId\`: Array of venue IDs to attach
- \`infrastructures\`: Array of infrastructure item IDs to attach
- \`orgId\`: Organization ID

**Response:**
- Returns the created network object with \`networkId\`
- Includes \`permissionInfra\` and \`permissionVenue\` arrays for items user lacks permission to attach
- HTTP Status 201 on success

**Behavior:**
- Unassigns any conflicting same-name networks before attaching
- Triggers infrastructure configuration process asynchronously
- Emits venue events for venue-level attachments
- Validates all venues/infrastructures against SSIDs constraints before creation

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`405\`: Maximum SSID limit reached for venues/infrastructure
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async create(
        @requestBody({
            description: "Creating a Network",
            content: {
                "application/json": {
                    schema: {
                        title: "NetworkResponse",
                        description: "Network Response",
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "networkName",
                            "networkTypeId",
                            "configuration",
                            "venueId",
                            "infrastructures",
                            "orgId"
                        ],
                        properties: Util._objectWithProperties(networkProperty, [
                            "networkName",
                            "networkTypeId",
                            "configuration",
                            "venueId",
                            "infrastructures",
                            "orgId",
                        ]) as SchemaObject,
                    },
                },
            },
        })
        network: any
    ): Promise<Network | undefined> {

        const identId = this.currentUser?.identityId;
        try {
            this.info(
                `Request Body network: ${JSON.stringify(
                    network
                )}`
            );

            await this.networkUtil.validateNetworkRequest(network, identId, this.toString());

            // Validate passpoint capabilities
            await this.validatePasspointCapabilities(network.orgId, network.configuration, identId);

            if (network?.configuration?.wireless?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE) {
                this.error(`create v1: user:${identId} attempted to create MULTI_PASSPHRASE network via v1 endpoint`);
                Util.throwCustomError(400, ErrorMessage.MULTI_PASSPHRASE_NOT_SUPPORTED, ErrorCode.MULTI_PASSPHRASE_NOT_SUPPORTED);
            }

            const validateOrg = await this.orgUtil.verifyParent(network.orgId, true);
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var notValidVenues: string[] = [];
            var validVenues: number[] = [];
            var notValidInfrastructure: string[] = [];
            var validInfrastructures: number[] = [];
            var permissionInfra: string[] = [];
            var permissionVenue: string[] = [];

            let result = await Promise.all([
                this.combineVenuewithNetwork(
                    network.venueId,
                    network.orgId,
                    network.networkName
                ),
                this.combineInfrawithNetwork(network.infrastructures, network.orgId, network.networkName)
            ])


            if (result[0]) {

                if (result[0].venues && result[0].venues.length) {
                    result[0].venues.map((item: any) => {
                        try {

                            this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
                            let netCount = item.net ? item.net : 0;

                            if (netCount + 1 > NUMBER_OF_SSID) {
                                notValidVenues.push(item.name);
                            } else {
                                validVenues.push(item.venue_id);
                            }
                        } catch (error) {
                            permissionVenue.push(item.name);
                            this.error(`invalid operation performed on ${item.venue_id}:${JSON.stringify(error)}`)
                        }

                    })
                }


                if (result[0].infrastructures && result[0].infrastructures.length) {
                    result[0].infrastructures.map((item: any) => {
                        try {

                            this.orgUtil.verifyVenueLevel({venueId: item.venueId, sessionId: network.orgId})
                            let netCount = item.net ? item.net : 0;

                            if (netCount + 1 > NUMBER_OF_SSID) {
                                notValidInfrastructure.push(item.infraDisplayName);
                            }
                        } catch (error) {
                            permissionInfra.push(item.infraDisplayName);
                            this.error(`invalid operation performed on ${item.infraItemId}:${JSON.stringify(error)}`)
                        }

                    })
                }

            }

            if (result[1]) {

                if (result[1] && result[1].length) {
                    result[1].map((item: any) => {
                        try {

                            if (!validVenues.includes(item.venue_id)) {
                                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
                                let netCount = item.net ? item.net : 0;

                                if (netCount + 1 > NUMBER_OF_SSID) {
                                    notValidInfrastructure.push(item.infra_display_name);
                                } else {
                                    validInfrastructures.push(item.infra_item_id);
                                }
                            }

                        } catch (error) {
                            permissionInfra.push(item.infra_display_name);
                            this.error(`invalid operation performed on ${item.infra_item_id}:${JSON.stringify(error)}`)
                        }

                    })
                }

            }

            this.orgUtil.verifyVenueLevel({sessionId: network.orgId});

            this.debug(
                `validVenues: ${JSON.stringify(
                    validVenues
                )}`
            );
            this.debug(
                `validInfrastructures: ${JSON.stringify(
                    validInfrastructures
                )}`
            );
            this.debug(
                `notValidVenues: ${JSON.stringify(
                    notValidVenues
                )}`
            );
            this.debug(
                `permissionVenue: ${JSON.stringify(
                    permissionVenue
                )}`
            );

            this.debug(
                `notValidInfrastructure: ${JSON.stringify(
                    notValidInfrastructure
                )}`
            );
            this.debug(
                `permissionInfra: ${JSON.stringify(
                    permissionInfra
                )}`
            );

            if (notValidVenues.length > 0) {
                this.response.status(405);
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NUMBER_OF_SSID + (notValidVenues),
                    ErrorCode.MAXIMUM_NUMBER_OF_SSID
                );
            }

            if (notValidInfrastructure.length > 0) {
                this.response.status(405);
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (notValidInfrastructure),
                    ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
                );
            }

            if ((!network.configuration?.domainIdentifier) || network.configuration?.domainIdentifier == "") {
                network.configuration.domainIdentifier = this.createUniqueDomainIdentifier(this.toString());
            }

            if (network.networkTypeId == 3 || network.networkTypeId == 4) {
                network.configuration.roamingOKC = this.networkUtil.generateRoamingOKC(identId, this.toString());
            }

            let networkObj = {
                networkName: network.networkName,
                configuration: network.configuration,
                networkTypeId: network.networkTypeId,
                orgId: network.orgId,
                description: network.configuration.description,
            };

            var response = await this.networkRepository.create(networkObj);
            this.debug(
                `NetworkRepo create() response: ${JSON.stringify(
                    response
                )}`
            );
            const netId = response.networkId;


            await this.networkUtil.unassignSameNetwork(validVenues, network.orgId, network.networkName, response.networkId, validInfrastructures, identId, this.toString());

            this.infraProcessUtil.createNetworkProcess(validInfrastructures, validVenues, netId, identId, this.toString());

            if (validVenues.length > 0) {
                const orgVenueEvent: orgVenueStructure[] = [{
                    orgId: network.orgId,
                    venues: validVenues
                }]
                this.cloudEventUtil.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
            }

            this.response.status(201);
            var finalResponse = JSON.parse(JSON.stringify(response));
            finalResponse.permissionInfra = permissionInfra;
            finalResponse.permissionVenue = permissionVenue;
            this.debug(
                `finalResponse: ${JSON.stringify(
                    finalResponse
                )}`
            );
            const retObj = Util._objectWithoutProperties(finalResponse, [
                "updatedAt",
                "createdAt",
                "isActive",
            ]);
            this.info(
                `Returning object: ${JSON.stringify(
                    retObj
                )}`
            );
            return retObj;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(e)}`
            );
            Util.throwInternalError(e);
        }
    }

    @post("/v2/network", {
        responses: {
            '201': {
                description: "Network V2 model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkV2Response",
                            description: "Network V2 Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkV2Property, [
                                    "wiredInfrastructure",
                                    "wiredVenues",
                                    "wirelessInfrastructure",
                                    "wirelessVenues",
                                    "venueCount",
                                    "infrastructureCount",
                                ])
                            },
                        },
                    },
                },
            },
        },
        summary: "Create a new network with wired and wireless support",
        description: `Creates a new network with comprehensive support for both wired and wireless configurations. Supports separate venue-level and infrastructure-level attachments for both wired and wireless networks.

**Key Validations:**
- Network name uniqueness validation
- Maximum SSID limit per venue (${NUMBER_OF_SSID}) for wireless attachments
- Organization validity and permissions
- Passpoint capability validation if enabled
- Uplink port validation for wired infrastructure
- Trusted port security restrictions
- Wired venue mapping validation
- External RADIUS/AAA server validation

**Auto-populated Fields:**
- \`mobilityDomain\`: Auto-generated if not provided for wireless networks
- \`roamingKey\`: Generated for MPSK_AAA/ENTERPRISE_AAA/MPSK_SERVICE networks
- \`mpskAuthToken\`: Generated for PAN networks with MPSK_SERVICE type
- \`color\`: Random color assigned for UI display

**Required Fields:**
- \`networkName\`: Name of the network
- \`networkServiceType\`: Service type (e.g., ACCESS, AP_UPLINK, FABRIC, PERSONAL_AREA_NETWORK)
- \`configuration\`: Configuration object containing \`wireless\` and/or \`general\` sections
- \`wiredInfrastructure\`: Array of wired infrastructure attachments (infraItemId, portIds)
- \`wiredVenues\`: Array of wired venue attachments (venueId, infraTypes with portIds)
- \`wirelessInfrastructure\`: Array of wireless infrastructure attachments (infraItemId, bands)
- \`wirelessVenues\`: Array of wireless venue attachments (venueId, bands)
- \`orgId\`: Organization ID

**Behavior:**
- Filters out wired infrastructure/ports already covered by venue-level mappings to avoid duplicates
- Deduplicates wireless infrastructure items when pushing wired configs
- Removes conflicting built-in network associations for wired attachments
- Triggers asynchronous configuration push for all attached devices
- Emits venue events for venue-level changes
- Creates database associations for wired port and venue mappings

**Response:**
- Returns created network with \`networkId\`
- Includes \`permissionVenue\` and \`permissionInfra\` arrays for items user lacks access to
- HTTP Status 201 on success

**Error Responses:**
- \`400\`: Invalid configuration or validation failure
- \`403\`: Invalid organization or insufficient permissions
- \`405\`: Maximum SSID limit exceeded
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async createV2(
        @requestBody({
            description: "Creating a Network (V2)",
            content: {
                "application/json": {
                    schema: {
                        title: "NetworkV2Request",
                        description: "Network V2 Request",
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "networkName",
                            "networkServiceType",
                            "configuration",
                            "wiredInfrastructure",
                            "wiredVenues",
                            "wirelessInfrastructure",
                            "wirelessVenues",
                            "orgId",
                        ],
                        properties: Util._objectWithoutProperties(networkV2Property, ["networkId", "venueCount",
                            "infrastructureCount"]) as SchemaObject,
                    },
                },
            },
        })
        network: any
    ): Promise<Network | undefined> {
        const identId = this.currentUser?.identityId;
        const tx = await this.networkRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        try {
            this.info(`Request Body network v2: ${JSON.stringify(network)}`);

            await this.networkUtil.validateV2NetworkRequest(network, identId, this.toString());

            // Validate passpoint capabilities
            await this.validatePasspointCapabilities(network.orgId, network.configuration, identId);

            // Validate multi-passphrase capabilities
            await this.validateMultiPassphraseCapabilities(network.orgId, network.configuration, this.currentUser.isShastaAdmin, identId);

            await this.networkUtil.externalValidation(this.currentUser.isShastaAdmin, network.configuration, network.wirelessInfrastructure, network.wirelessVenues, identId);

            await this.networkUtil.validateUplinkPorts(network.networkServiceType, network.wiredInfrastructure, identId, `user:${identId} POST /network/v2`);

            // Validate trustedPort security restriction
            this.networkUtil.validateTrustedPortRestriction(network, undefined, undefined, `user:${identId} POST /network/v2`);

            // Validate wiredVenue mappings
            await this.networkUtil.validateWiredVenue(network.wiredVenues, network.orgId, identId);

            const validateOrg = await this.orgUtil.verifyParent(network.orgId, true);
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            // Remove infras/ports that are already covered by venue-level mappings
            if (network.wiredVenues && network.wiredVenues.length > 0 && network.wiredInfrastructure && network.wiredInfrastructure.length > 0) {
                const {wiredVenues, wiredInfrastructure} = await this.filterWiredInfrasInWiredVenues(network.wiredVenues, network.wiredInfrastructure);
                network.wiredVenues = wiredVenues;
                network.wiredInfrastructure = wiredInfrastructure;
            }

            var notValidVenues: string[] = [];
            var validVenues: number[] = [];
            var notValidInfrastructure: string[] = [];
            var validInfrastructures: number[] = [];
            var permissionInfra: string[] = [];
            var permissionVenue: string[] = [];

            // derive unique, valid infraItemIds from wirelessInfrastructure
            const {vIds, infraIds} = this.networkUtil.getIdsFromMapping(network.wirelessVenues, network.wirelessInfrastructure, identId) || {vIds: [], infraIds: []};


            const [venueCombine, infraCombine, wiredCombine, wiredVenueCombine] = await Promise.all([
                this.combineVenuewithNetwork(
                    vIds,
                    network.orgId,
                    network.networkName
                ),
                this.combineInfrawithNetwork(infraIds, network.orgId, network.networkName),
                this.combineWiredInfrawithNetwork(network.wiredInfrastructure, network.orgId, network.networkServiceType, false),
                network.wiredVenues?.length ? this.combineWiredVenuesWithNetwork(network.wiredVenues, network.orgId, network.networkServiceType, false) : null
            ]);

            var validWiredInfrastructures: any[] = [];
            var validWiredVenues: any[] = [];

            if (venueCombine?.venues?.length) {
                venueCombine.venues.map((item: any) => {
                    try {
                        this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId});
                        let netCount = item.net ? item.net : 0;
                        if (netCount + 1 > NUMBER_OF_SSID) {
                            notValidVenues.push(item.name);
                        } else {
                            validVenues.push(item.venue_id);
                        }
                    } catch (error) {
                        permissionVenue.push(item.name);
                        this.error(`invalid operation performed on ${item.venue_id}:${JSON.stringify(error)}`);
                    }
                });
            }

            // Check infrastructures from venues
            if (venueCombine?.infrastructures?.length) {
                venueCombine.infrastructures.map((item: any) => {
                    try {
                        this.orgUtil.verifyVenueLevel({venueId: item.venueId, sessionId: network.orgId});
                        let netCount = item.net ? item.net : 0;
                        if (netCount + 1 > NUMBER_OF_SSID) {
                            notValidInfrastructure.push(item.infraDisplayName);
                        }
                    } catch (error) {
                        permissionInfra.push(item.infraDisplayName);
                        this.error(`invalid operation performed on ${item.infraItemId}:${JSON.stringify(error)}`);
                    }
                });
            }

            if (infraCombine?.length) {
                infraCombine.map((item: any) => {
                    try {
                        // Only check infrastructures not already checked from venues
                        if (!validVenues.includes(item.venue_id)) {
                            this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId});
                            let netCount = item.net ? item.net : 0;
                            if (netCount + 1 > NUMBER_OF_SSID) {
                                notValidInfrastructure.push(item.infra_display_name);
                            } else {
                                validInfrastructures.push(item.infra_item_id);
                            }
                        }
                    } catch (error) {
                        permissionInfra.push(item.infra_display_name);
                        this.error(`invalid operation performed on ${item.infra_item_id}:${JSON.stringify(error)}`);
                    }
                });
            }

            this.orgUtil.verifyVenueLevel({sessionId: network.orgId});

            // Handle wired infrastructure validation results
            if (wiredCombine) {
                if (wiredCombine.validInfrastructures && wiredCombine.validInfrastructures.length > 0) {
                    validWiredInfrastructures = wiredCombine.validInfrastructures;
                }
                if (wiredCombine.permissionInfra && wiredCombine.permissionInfra.length > 0) {
                    permissionInfra.push(...wiredCombine.permissionInfra);
                }
            }

            // Handle wired venue validation results
            if (wiredVenueCombine) {
                if (wiredVenueCombine.validVenues && wiredVenueCombine.validVenues.length > 0) {
                    validWiredVenues = wiredVenueCombine.validVenues;
                }
                if (wiredVenueCombine.permissionVenue && wiredVenueCombine.permissionVenue.length > 0) {
                    permissionVenue.push(...wiredVenueCombine.permissionVenue);
                }
            }

            if (notValidVenues.length > 0) {
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NUMBER_OF_SSID + (notValidVenues),
                    ErrorCode.MAXIMUM_NUMBER_OF_SSID
                );
            }

            if (notValidInfrastructure.length > 0) {
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (notValidInfrastructure),
                    ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
                );
            }

            // Seed mobilityDomain if missing
            if (network.hasOwnProperty('configuration') && network.configuration.hasOwnProperty('wireless') && Object.keys(network.configuration.wireless).length > 0) {
                if (!network?.configuration?.wireless?.mobilityDomain || network?.configuration?.wireless?.mobilityDomain === "") {
                    network.configuration.wireless = network.configuration.wireless || {};
                    network.configuration.wireless.mobilityDomain = this.createUniqueDomainIdentifier(this.toString());
                }

                network.configuration.wireless = this.networkUtil.updateWirelessConfigurationObject(network.configuration.wireless, identId);

                if (network?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_AAA ||
                    network?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.ENTERPRISE_AAA ||
                    network?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE) {
                    if (network?.configuration?.wireless?.aaa) {
                        network.configuration.wireless.aaa.roamingKey = this.networkUtil.generateRoamingOKC(identId, this.toString());
                    }
                }
            }

            const networkObj = {
                networkName: network.networkName,
                configuration: network.configuration,
                networkTypeId: network?.configuration?.wireless?.passpoint ? 6 : (network?.networkTypeId ?? null),
                networkServiceType: network.networkServiceType,
                orgId: network.orgId,
                description: network?.description,
                updatedAt: new Date(),
                color: Util.getRandomColor(),
                builtIn: false
            };

            if (network.networkServiceType == 'PERSONAL_AREA_NETWORK' && network?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE) {
                this.info(`Generating MPSK Auth Token for PAN network creation`);
                const mpskAuthToken = this.networkUtil.generateRoamingOKC(identId, this.toString());
                networkObj.configuration.wireless.mpskAuthToken = mpskAuthToken;
            }

            if (network?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE) {
                this.info(`Generating MPSK Auth Token for MULTI_PASSPHRASE network creation`);
                const mpskAuthToken = this.networkUtil.generateRoamingOKC(identId, this.toString());
                networkObj.configuration.wireless.mpskAuthToken = mpskAuthToken;
            }

            const net = await this.networkRepository.create(networkObj as any,options);
            this.debug(`NetworkRepo create() net: ${JSON.stringify(net)}`);

            const networkId = net?.networkId;

            // Assign venues/infras
            await this.networkUtil.unassignSameNetwork(validVenues, network.orgId, network.networkName, networkId, validInfrastructures, identId, this.toString(), options);

            const filtered = this.filterIdsFromMapping(network.wirelessVenues, validVenues, network.wirelessInfrastructure, validInfrastructures, identId);
            network.wirelessVenues = filtered?.wirelessVenues;
            network.wirelessInfrastructure = filtered?.wirelessInfrastructures;

            // All association inserts must happen inside the open transaction so the
            // InfraNetwork / AttachedNetwork / WiredPortNetworkMapping / VenueNetworkPortMapping
            // FK references to this Network row resolve. Kafka/config pushes run after commit.
            await this.infraProcessUtil.createV2NetworkAssociations(network.wirelessInfrastructure, network.wirelessVenues, networkId, identId, this.toString(), options);

            if (validWiredInfrastructures && validWiredInfrastructures.length > 0 && networkId) {
                await this.removeBuiltInNetworkAssociations(validWiredInfrastructures, network.networkServiceType, identId, options);
                await this.infraProcessUtil.createWiredNetworkAssignments(validWiredInfrastructures, networkId, identId, this.toString(), options);
            }

            if (validWiredVenues && validWiredVenues.length > 0 && networkId) {
                //await this.removeWiredVenueBuiltInAssociations(validWiredVenues, network.networkServiceType, identId, options);
                await this.infraProcessUtil.createWiredVenueNetworkAssignments(validWiredVenues, networkId, identId, this.toString(), options);
            }

            this.response.status(201);
            const createdNetworkData = await this.networkRepository.findOne({
                where: {networkId: networkId, isActive: true},
            }, options);

            const wirelessConfig = (createdNetworkData?.configuration as any)?.wireless;
            if (wirelessConfig?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE) {
                const entries = wirelessConfig.passphrases || [];
                const ssid = wirelessConfig.ssid;
                const authToken = wirelessConfig.mpskAuthToken;

                const networkId = createdNetworkData?.networkId!;

                const result: MpskResult =
                    await this.networkUtil.handleMultiPassphrase(
                    network?.createdAt ? new Date(network.createdAt).toISOString() : new Date().toISOString(),
                    this.currentUser?.userName!,
                    networkId,
                    entries,
                    authToken,
                    ssid,
                    );

                if (result.success) {
                    this.info(`MPSK success for network ${networkId}`);
                }

                else if (result.failedCount === entries.length) {
                    this.warn(`All passphrases failed for network ${networkId}`);
                        Util.throwCustomError(
                        422,
                        ErrorMessage.ALL_PASSPHRASES_FAILED,
                        ErrorCode.ALL_PASSPHRASES_FAILED
                    );
                }

                else if (result.failedCount > 0) {
                    this.warn(
                    `Partial success for network ${networkId}, updating config`,
                    );

                    const config: any = createdNetworkData?.configuration || {};
                    const wireless: any = config.wireless || {};
                    const existingPassphrases =
                    wireless.passphrases || [];

                    const failedSet = new Set(result.failedEntries);

                    const updatedPassphrases = existingPassphrases.filter(
                    (p: any) => !failedSet.has(p.password),
                    );

                    await this.networkRepository.updateById(
                    networkId,
                    {
                            configuration: {
                            ...config,
                            wireless: {
                            ...wireless,
                            passphrases: updatedPassphrases,
                            },
                        },
                    },options
                    );
                }
            }


            const res = JSON.parse(JSON.stringify(createdNetworkData));
            res.permissionVenue = permissionVenue;
            res.permissionInfra = permissionInfra;

            await tx.commit();

            // Post-commit: AP/switch config pushes and venue events. These have external
            // side effects (Kafka, infra config writes) that must not run if the tx rolls back,
            // and they need the committed Network row to be visible to other connections.
            this.infraProcessUtil.pushV2NetworkConfigs(network.wirelessInfrastructure, network.wirelessVenues, identId, this.toString())
                .catch((err: any) => this.error(`createV2: Error in pushV2NetworkConfigs: ${Util.stringifyError(err)}`));

            if ((validWiredInfrastructures?.length > 0 || validWiredVenues?.length > 0) && networkId) {
                this.infraProcessUtil.pushWiredInfraConfigs({
                    wiredInfras: validWiredInfrastructures || [],
                    wiredVenues: validWiredVenues || [],
                    wirelessInfraIds: (network.wirelessInfrastructure || []).map((i: any) => i.infraItemId).filter(Boolean),
                    wirelessVenueIds: (network.wirelessVenues || []).map((v: any) => v.venueId).filter(Boolean),
                    identityId: identId,
                    logPrefix: this.toString()
                }).catch((err: any) => this.error(`createV2: Error in pushWiredInfraConfigs: ${Util.stringifyError(err)}`));
            }

            const venueEvent: orgVenueStructure[] = validVenues.length ? [{orgId: network.orgId, venues: validVenues}] : [];
            if (venueEvent.length > 0) {
                this.cloudEventUtil.createVenueEvent(venueEvent, OPERATION_NETWORK, identId);
            }

            return res;

        } catch (err) {
            await tx.rollback();
            this.error(`createV2: Error in create v2: ${Util.stringifyError(err)}`);
            throw err;
        }
    }

    @patch("/v2/network/{id}", {
        responses: {
            '200': {
                description: "Network V2 PATCH success",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkV2Response",
                            description: "Network V2 Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkV2Property, [
                                    "wiredInfrastructure",
                                    "wiredVenues",
                                    "wirelessInfrastructure",
                                    "wirelessVenues",
                                    "venueCount",
                                    "infrastructureCount",
                                ])
                            },
                        },
                    },
                },
            },
        },
        summary: "Partially update a network with wired/wireless config",
        description: `Partially updates an existing network using PATCH semantics. Only fields provided in the request are updated; others remain unchanged. Supports updating configuration, attachments, and metadata.

**Key Validations:**
- Network existence and ownership validation
- Organization permissions validation
- Prevents \`networkType\` changes in wireless configuration
- Prevents manual \`untaggedVlan\` modification for built-in FABRIC networks
- Validates \`mgmtVlan\` only allowed on AP_UPLINK networks and must differ from \`untaggedVlan\`
- Trusted port security restrictions
- Uplink port validation for wired infrastructure
- Wired venue mapping validation
- External RADIUS/AAA validation
- Passpoint capability validation
- IEEE 802.11k modification restricted for non-Shasta admins
- Built-in network removal validation (ensures switches aren't orphaned)

**Auto-populated Fields:**
- \`mobilityDomain\`: Generated if wireless config added without one
- \`roamingKey\`: Generated for MPSK_AAA/ENTERPRISE_AAA/MPSK_SERVICE if missing
- \`mpskAuthToken\`: Generated if wireless MPSK_SERVICE added to PAN networks
- \`updatedAt\`: Automatically set to current timestamp

**Path Parameters:**
- \`id\`: Network ID to update

**Query Parameters:**
- \`orgId\`: Organization ID (required)

**Request Body (all optional):**
- \`networkName\`: Network name
- \`description\`: Network description
- \`configuration\`: Partial configuration object (deep merged with existing)
- \`wirelessInfrastructure\`: Array to replace wireless infrastructure attachments
- \`wirelessVenues\`: Array to replace wireless venue attachments
- \`wiredInfrastructure\`: Array to replace wired infrastructure/port mappings
- \`wiredVenues\`: Array to replace wired venue/port mappings

**Behavior:**
- Deep merges \`configuration\` object with existing configuration
- Empty \`passpoint.advanced\` object normalized to null (triggers deletion)
- Filters wired infra/ports already covered by venue-level mappings
- Compares requested attachments with existing to determine creates/updates/deletes
- Port-level granularity: Adding ports to existing infrastructure creates new mappings
- Removes built-in network associations when adding wired attachments
- Triggers asynchronous config push for affected devices
- Emits venue events for all affected venues
- Emits Kafka event for PAN network SSID changes

**Response:**
- Returns updated network object
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid configuration, VLAN modification attempt on built-in network, or networkType change attempt
- \`403\`: Insufficient permissions or IEEE 802.11k modification by non-admin
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async updateV2ById(
        @param(networkIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @requestBody({
            description: "Partially updating a Network (V2)",
            content: {
                "application/json": {
                    schema: {
                        title: "NetworkV2PatchRequest",
                        description: "Network V2 Patch Request - all fields optional",
                        type: "object",
                        additionalProperties: false,
                        properties: Util._objectWithoutProperties(networkV2PatchProperty, ["networkId", "venueCount", "infrastructureCount", "orgId", "networkServiceType"]) as SchemaObject,
                    },
                },
            },
        })
        network: any
    ): Promise<Network | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`updateV2ById: Request Body network v2 PATCH: ${JSON.stringify(network)}`);

            // Normalize empty advanced object to null (triggers deletion in PATCH merge)
            if (network?.configuration?.wireless?.passpoint?.advanced &&
                typeof network.configuration.wireless.passpoint.advanced === 'object' &&
                !Array.isArray(network.configuration.wireless.passpoint.advanced) &&
                Object.keys(network.configuration.wireless.passpoint.advanced).length === 0) {
                this.info(`updateV2ById: Normalizing empty passpoint.advanced object to null for deletion semantics`);
                network.configuration.wireless.passpoint.advanced = null;
            }

            // Fetch existing network
            const existingNet: any = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true, orgId: orgId},
            });

            this.debug(`updateV2ById: existingNet: ${JSON.stringify(existingNet)}`);

            if (!existingNet) {
                this.error(`updateV2ById: Error: ${ErrorMessage.NETWORK_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.NETWORK_NOT_FOUND, ErrorCode.NETWORK_NOT_FOUND);
            }

            // Validate organization permissions
            const validateOrg = await this.orgUtil.verifyParent(orgId, true);
            this.debug(`updateV2ById: ValidateOrg result: ${validateOrg}`);

            if (!validateOrg) {
                this.error(`updateV2ById: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION);
            }

            this.orgUtil.verifyVenueLevel({sessionId: orgId});
            const existingVlan = existingNet.configuration?.general?.untaggedVlan;
            const newVlan = network.configuration?.general?.untaggedVlan;
            const mgmtVlan = network.configuration?.general?.mgmtVlan;
            const effectiveUntaggedVlan = newVlan ?? existingVlan;

            const hasChanges = newVlan !== existingVlan;

            // Remove infras/ports that are already covered by venue-level mappings
            if (network.wiredVenues && network.wiredVenues.length > 0 && network.wiredInfrastructure && network.wiredInfrastructure.length > 0) {
                const {wiredVenues, wiredInfrastructure} = await this.filterWiredInfrasInWiredVenues(network.wiredVenues, network.wiredInfrastructure);
                network.wiredVenues = wiredVenues;
                network.wiredInfrastructure = wiredInfrastructure;
            }

            // Prevent manual modification of taggedVlan for built-in networks
            if (existingNet.builtIn && existingNet.networkServiceType === "FABRIC" && hasChanges) {
                this.error(`updateV2ById: Error: Cannot manually modify untaggedVlan for built-in network ${id}`);
                Util.throwCustomError(400, ErrorMessage.INVALID_CUSTOM_TRUNK_VLAN, ErrorCode.INVALID_CUSTOM_TRUNK_VLAN);
            }

            if (mgmtVlan && (!existingNet.builtIn || mgmtVlan === effectiveUntaggedVlan)) {
                this.error(`updateV2ById: Error: Cannot add Management Vlan to non built-in network ${id}`);
                Util.throwCustomError(400, ErrorMessage.MGMT_VLAN_AP_UPLINK_RESTRICTION, ErrorCode.MGMT_VLAN_AP_UPLINK_RESTRICTION);
            }

            // Validate trustedPort security restriction
            this.networkUtil.validateTrustedPortRestriction(network, existingNet, id, `user:${identId} PATCH /network/v2`);

            if (network?.configuration && network?.configuration?.wireless?.networkType &&
                existingNet?.configuration?.wireless?.networkType &&
                network.configuration.wireless.networkType !== existingNet.configuration.wireless.networkType) {
                this.error(`updateV2ById: Error: Cannot change networkType in wireless configuration`);
                Util.throwCustomError(400, ErrorMessage.NETWORK_TYPE_CANNOT_CHANGE, ErrorCode.NETWORK_TYPE_CANNOT_CHANGE);
            }

            await this.networkUtil.externalValidation(this.currentUser.isShastaAdmin, network?.configuration, network?.wirelessInfrastructure ?? [], network?.wirelessVenues ?? [], identId);
            await this.networkUtil.validateUplinkPorts(existingNet.networkServiceType, network.wiredInfrastructure, identId, `user:${identId} PATCH /network/v2`);

            // Validate wiredVenue mappings if provided
            if (network.wiredVenues) {
                await this.networkUtil.validateWiredVenue(network.wiredVenues, orgId, identId);
            }

            const mergedConfig = await this.configUtil.applyConfigPatch(identId, existingNet.configuration ?? {}, network.configuration ?? {});

            // Validate passpoint capabilities with payload only (not merged config)
            await this.validatePasspointCapabilities(orgId, network.configuration ?? {}, identId);

            // Validate multi-passphrase capabilities against merged (effective) config
            await this.validateMultiPassphraseCapabilities(orgId, mergedConfig, this.currentUser.isShastaAdmin, identId);

            // Preserve mobilityDomain if not provided in patch

            if (mergedConfig.hasOwnProperty('wireless') && Object.keys(mergedConfig.wireless).length > 0) {
                if (!mergedConfig?.wireless?.mobilityDomain || mergedConfig?.wireless?.mobilityDomain === "") {
                    mergedConfig.wireless = mergedConfig.wireless || {};
                    mergedConfig.wireless.mobilityDomain = this.createUniqueDomainIdentifier(this.toString());
                }
            }

            // If wireless settings are newly added and networkType is MPSK_SERVICE for PAN, add mpskAuthToken
            if (
                existingNet?.networkServiceType === 'PERSONAL_AREA_NETWORK' &&
                mergedConfig?.wireless?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE &&
                !existingNet?.configuration?.wireless?.mpskAuthToken &&
                !mergedConfig?.wireless?.mpskAuthToken
            ) {
                this.info(`updateV2ById: Generating MPSK Auth Token for newly added wireless config`);
                const mpskAuthToken = this.networkUtil.generateRoamingOKC(identId, this.toString());
                mergedConfig.wireless.mpskAuthToken = mpskAuthToken;
            }

            // Handle roaming key for legacy networkTypeId 3 or 4 (V2: roamingKey under wireless)
            if (existingNet?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_AAA ||
                existingNet?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.ENTERPRISE_AAA ||
                existingNet?.configuration?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE) {
                if (mergedConfig.wireless && mergedConfig?.wireless?.aaa && !mergedConfig?.wireless?.aaa?.roamingKey) {
                    mergedConfig.wireless.aaa.roamingKey = existingNet.configuration?.wireless?.aaa?.roamingKey ?? this.networkUtil.generateRoamingOKC(identId, this.toString());
                }
            }

            // Validate IEEE 802.11k changes for non-Shasta admins (V2: ieee80211k under wireless)
            if (!this.currentUser.isShastaAdmin && network.configuration?.wireless?.ieee80211k) {
                const dbConfiguration = JSON.parse(JSON.stringify(existingNet.configuration?.wireless || {}));
                const requestConfiguration = JSON.parse(JSON.stringify(mergedConfig.wireless || {}));

                if (dbConfiguration.ieee80211k && requestConfiguration.ieee80211k) {
                    // Remove neighbor-reports.enable from comparison (restricted field)
                    if (dbConfiguration.ieee80211k["neighbor-reports"]) {
                        delete dbConfiguration.ieee80211k["neighbor-reports"].enable;
                    }
                    if (requestConfiguration.ieee80211k["neighbor-reports"]) {
                        delete requestConfiguration.ieee80211k["neighbor-reports"].enable;
                    }

                    if (!isEqual(dbConfiguration.ieee80211k, requestConfiguration.ieee80211k)) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.INSUFFICIENT_SCOPE,
                            ErrorCode.INSUFFICIENT_SCOPE
                        );
                    }
                }
            }

            if (mergedConfig?.wireless && mergedConfig?.wireless?.ieee80211k && mergedConfig.wireless?.ieee80211k?.["neighbor-reports"] && !mergedConfig.wireless?.ieee80211k?.["neighbor-reports"].hasOwnProperty("band-config")) {
                mergedConfig.wireless = this.networkUtil.updateWirelessConfigurationObject(mergedConfig.wireless, identId);
            }

            // Prepare merged network object for validation
            const mergedNetwork = {
                networkId: id,
                networkName: network.networkName ?? existingNet.networkName,
                networkServiceType: existingNet.networkServiceType,
                configuration: mergedConfig,
                orgId: orgId,
                builtIn: existingNet.builtIn,
                wirelessVenues: network.wirelessVenues,
                wirelessInfrastructure: network.wirelessInfrastructure,
                wiredInfrastructure: network.wiredInfrastructure,
                wiredVenues: network.wiredVenues,
            };

            // Validate merged network (only if configuration changed)
            if (network.configuration) {
                await this.networkUtil.validateV2NetworkRequest(mergedNetwork, identId, this.toString());
            }

            // Handle attachment updates only if arrays are provided
            let validVenues: number[] = [];
            let validInfrastructures: number[] = [];
            let venueCreate: any[] = [];
            let venueUpdate: any[] = [];
            let venueDelete: number[] = [];
            let infraCreate: any[] = [];
            let infraUpdate: any[] = [];
            let infraDelete: number[] = [];
            let wiredCreate: any[] = [];
            let wiredUpdate: any[] = [];
            let wiredDelete: any[] = [];
            let wiredVenueCreate: any[] = [];
            let wiredVenueDelete: any[] = [];
            let wiredVenueUpdate: any[] = [];

            if (network?.wirelessVenues !== undefined || network?.wirelessInfrastructure !== undefined) {
                // Fetch existing attachments
                const [existingVenues, existingInfras] = await Promise.all([
                    this.attachedNetworkRepository.find({where: {networkId: id}}),
                    this.infraNetworkRepository.find({where: {networkId: id}})
                ]);

                // Process venue attachments if provided
                if (network.wirelessVenues !== undefined) {
                    const requestedVenueIds = network.wirelessVenues?.map((v: any) => v.venueId) || [];
                    const existingVenueIds = existingVenues.map(v => v.venueId).filter((id): id is number => id !== undefined);

                    // Determine creates and deletes
                    venueDelete = existingVenueIds.filter(id => !requestedVenueIds.includes(id));
                    const venueCreateIds = requestedVenueIds.filter((id: number) => !existingVenueIds.includes(id));

                    // Determine updates (existing venues with different bands)
                    network.wirelessVenues?.forEach((reqVenue: any) => {
                        venueUpdate.push(reqVenue);
                    });

                    // Validate new venues
                    if (venueCreateIds.length > 0 || venueUpdate.length > 0) {
                        const vIds = [...venueCreateIds, ...venueUpdate.map((v: any) => v.venueId)];
                        const venueCombine = await this.combineVenuewithNetwork(vIds, orgId, mergedNetwork.networkName);

                        if (venueCombine?.venues) {
                            validVenues = venueCombine.venues.map((v: any) => v.venue_id);
                            venueCreate = network.wirelessVenues.filter((v: any) => venueCreateIds.includes(v.venueId) && validVenues.includes(v.venueId));
                        }
                    }
                }

                // Process infra attachments if provided
                if (network.wirelessInfrastructure !== undefined) {
                    const requestedInfraIds = network.wirelessInfrastructure?.map((i: any) => i.infraItemId) || [];
                    const existingInfraIds = existingInfras.map(i => i.infraItemId).filter((id): id is number => id !== undefined);

                    // Determine creates and deletes
                    infraDelete = existingInfraIds.filter(id => !requestedInfraIds.includes(id));
                    const infraCreateIds = requestedInfraIds.filter((id: number) => !existingInfraIds.includes(id));

                    // Determine updates (existing infras with different bands)
                    network.wirelessInfrastructure?.forEach((reqInfra: any) => {
                        infraUpdate.push(reqInfra);
                    });

                    // Validate new infras
                    if (infraCreateIds.length > 0 || infraUpdate.length > 0) {
                        const infraIds = [...infraCreateIds, ...infraUpdate.map((i: any) => i.infraItemId)];
                        const infraCombine = await this.combineInfrawithNetwork(infraIds, orgId, mergedNetwork.networkName);

                        if (infraCombine?.length) {
                            validInfrastructures = infraCombine.map((i: any) => i.infra_item_id);
                            infraCreate = network.wirelessInfrastructure.filter((i: any) => infraCreateIds.includes(i.infraItemId) && validInfrastructures.includes(i.infraItemId));
                        }
                    }
                }
            }

            // Handle wired infrastructure updates if provided
            if (network.wiredInfrastructure !== undefined) {
                // Fetch existing wired port mappings
                const existingWiredMappings = await this.infrastructureRepository.execute(
                    `SELECT wpnm.infra_item_id, array_agg(wpnm.port_id) as port_ids
           FROM public."WiredPortNetworkMapping" wpnm
           WHERE wpnm.network_id = $1
           GROUP BY wpnm.infra_item_id`,
                    [id]
                );

                const requestedWiredInfraIds = (network.wiredInfrastructure || []).map((w: any) => w.infraItemId);
                const existingWiredInfraIds = existingWiredMappings.map((m: any) => m.infra_item_id);

                // Determine deletes for entire infrastructures being removed
                const wiredDeleteInfraIds = existingWiredInfraIds.filter((id: number) => !requestedWiredInfraIds.includes(id));
                wiredDelete = wiredDeleteInfraIds.map((infraItemId: number) => {
                    const mapping = existingWiredMappings.find((m: any) => m.infra_item_id === infraItemId);
                    return {
                        infraItemId,
                        portIds: mapping?.port_ids || []
                    };
                });

                // Check for partial port deletions within infrastructures that remain
                (network.wiredInfrastructure || []).forEach((reqWired: any) => {
                    const existing = existingWiredMappings.find((m: any) => m.infra_item_id === reqWired.infraItemId);
                    if (existing) {
                        const existingPorts = existing.port_ids || [];
                        const requestedPorts = reqWired.portIds || [];
                        const portsToDelete = existingPorts.filter((portId: number) => !requestedPorts.includes(portId));

                        if (portsToDelete.length > 0) {
                            wiredDelete.push({
                                infraItemId: reqWired.infraItemId,
                                portIds: portsToDelete
                            });
                        }
                    }
                });

                // Determine creates and updates at port-level
                const wiredCreateIds: number[] = [];
                const wiredUpdateIds: number[] = [];
                const portLevelUpdates: Map<number, number[]> = new Map(); // infraItemId -> new portIds to insert

                (network.wiredInfrastructure || []).forEach((reqWired: any) => {
                    const existing = existingWiredMappings.find((m: any) => m.infra_item_id === reqWired.infraItemId);
                    if (existing) {
                        // Infrastructure exists - add to update list for config rebuild
                        wiredUpdateIds.push(reqWired.infraItemId);

                        // Check which ports are new
                        const existingPorts = existing.port_ids || [];
                        const newPorts = reqWired.portIds.filter((portId: number) => !existingPorts.includes(portId));

                        if (newPorts.length > 0) {
                            // Has new ports that need to be inserted
                            portLevelUpdates.set(reqWired.infraItemId, newPorts);
                        }
                    } else {
                        // Infrastructure doesn't exist at all, create all ports
                        wiredCreateIds.push(reqWired.infraItemId);
                    }
                });

                // Validate wired infrastructure changes
                if (wiredCreateIds.length > 0 || wiredUpdateIds.length > 0) {
                    const wiredToValidate = (network.wiredInfrastructure || []).filter((w: any) =>
                        wiredCreateIds.includes(w.infraItemId) || wiredUpdateIds.includes(w.infraItemId)
                    );

                    if (wiredToValidate.length > 0) {
                        const wiredValidation = await this.updateWiredInfrawithNetwork(
                            wiredToValidate,
                            orgId,
                            id,
                            mergedNetwork.networkName,
                            existingNet.networkServiceType,
                            existingNet.builtIn
                        );

                        if (wiredValidation) {
                            wiredCreate = wiredValidation.createInfrastructures || [];
                            wiredUpdate = wiredValidation.updateInfrastructures || [];
                        }
                    }
                }
            }

            // check for remove wired ports
            await this.networkUtil.validateUplinkPorts(existingNet.networkServiceType, wiredDelete, identId, `user:${identId} PATCH /network/v2`, true);

            // Handle wired venue updates if provided
            if (network.wiredVenues !== undefined) {
                // Fetch existing wired port mappings
                const existingWiredVenueMappings = await this.infrastructureRepository.execute(
                    `SELECT vnpm.venue_id, vnpm.infra_type_id, array_agg(vnpm.port_id) as port_ids
                     FROM public."VenueNetworkPortMapping" vnpm
                     WHERE vnpm.network_id = $1
                     GROUP BY vnpm.venue_id, vnpm.infra_type_id`,
                    [id]
                );

                // Build a set of requested venue-infraType pairs
                const requestedVenueInfraPairs = new Set<string>(
                    (network.wiredVenues || []).flatMap((w: any) =>
                        (w.infraTypes || []).map((it: any) => `${w.venueId}-${it.infraTypeId}`)
                    )
                );

                // Build a set of existing venue-infraType pairs
                const existingVenueInfraPairs = new Set<string>(
                    existingWiredVenueMappings.map((m: any) => `${m.venue_id}-${m.infra_type_id}`)
                );

                // Determine deletes for entire venue-infraType pairs being removed
                const wiredDeleteVenuePairs = Array.from(existingVenueInfraPairs).filter(
                    (pair: string) => !requestedVenueInfraPairs.has(pair)
                );

                wiredVenueDelete = wiredDeleteVenuePairs.map((pair: string) => {
                    const [venueId, infraTypeId] = pair.split('-').map(Number);
                    const mapping = existingWiredVenueMappings.find(
                        (m: any) => m.venue_id === venueId && m.infra_type_id === infraTypeId
                    );
                    return {
                        venueId,
                        infraTypeId,
                        portIds: mapping?.port_ids || []
                    };
                });

                // Check for partial port deletions within venue-infraType pairs that remain
                (network.wiredVenues || []).forEach((reqVenue: any) => {
                    (reqVenue.infraTypes || []).forEach((infraType: any) => {
                        const existing = existingWiredVenueMappings.find(
                            (m: any) => m.venue_id === reqVenue.venueId && m.infra_type_id === infraType.infraTypeId
                        );
                        if (existing) {
                            const existingPorts = existing.port_ids || [];
                            const requestedPorts = infraType.portIds || [];
                            const portsToDelete = existingPorts.filter(
                                (portId: number) => !requestedPorts.includes(portId)
                            );
                            if (portsToDelete.length > 0) {
                                wiredVenueDelete.push({
                                    venueId: reqVenue.venueId,
                                    infraTypeId: infraType.infraTypeId,
                                    portIds: portsToDelete
                                });
                            }
                        }
                    });
                });

                // Determine creates and updates at port-level
                const wiredVenueCreateIds: {venueId: number; infraTypeId: number}[] = [];
                const wiredVenueUpdateIds: {venueId: number; infraTypeId: number}[] = [];
                const portLevelUpdates: Map<number, Map<number, number[]>> = new Map(); // venueId -> infraTypeId -> new portIds to insert

                (network.wiredVenues || []).forEach((reqVenue: any) => {
                    (reqVenue.infraTypes || []).forEach((infraType: any) => {
                        const existing = existingWiredVenueMappings.find(
                            (m: any) => m.venue_id === reqVenue.venueId && m.infra_type_id === infraType.infraTypeId
                        );
                        if (existing) {
                            // Venue-infraType pair exists - add to update list for config rebuild
                            wiredVenueUpdateIds.push({venueId: reqVenue.venueId, infraTypeId: infraType.infraTypeId});

                            // Check which ports are new
                            const existingPorts = existing.port_ids || [];
                            const newPorts = (infraType.portIds || []).filter((portId: number) => !existingPorts.includes(portId));

                            if (newPorts.length > 0) {
                                if (!portLevelUpdates.has(reqVenue.venueId)) {
                                    portLevelUpdates.set(reqVenue.venueId, new Map());
                                }
                                const venueMap = portLevelUpdates.get(reqVenue.venueId)!;
                                if (!venueMap.has(infraType.infraTypeId)) {
                                    venueMap.set(infraType.infraTypeId, []);
                                }
                                venueMap.get(infraType.infraTypeId)!.push(...newPorts);
                            }
                        } else {
                            // Venue-infraType pair doesn't exist at all, create all ports
                            wiredVenueCreateIds.push({venueId: reqVenue.venueId, infraTypeId: infraType.infraTypeId});
                        }
                    });
                });

                // Validate wired venue changes
                if (wiredVenueCreateIds.length > 0 || wiredVenueUpdateIds.length > 0) {
                    // Build a list of venue-infraType pairs to validate
                    const wiredVenueToValidate = (network.wiredVenues || []).flatMap((w: any) =>
                        (w.infraTypes || [])
                            .filter((it: any) =>
                                wiredVenueCreateIds.some((id) => id.venueId === w.venueId && id.infraTypeId === it.infraTypeId) ||
                                wiredVenueUpdateIds.some((id) => id.venueId === w.venueId && id.infraTypeId === it.infraTypeId)
                            )
                            .map((it: any) => ({
                                venueId: w.venueId,
                                infraTypes: [it]
                            }))
                    );

                    if (wiredVenueToValidate.length > 0) {
                        const wiredVenueValidation = await this.updateWiredVenuesWithNetwork(
                            wiredVenueToValidate,
                            orgId,
                            id,
                            existingNet.networkServiceType,
                            existingNet.builtIn
                        );

                        if (wiredVenueValidation) {
                            wiredVenueCreate = wiredVenueValidation.createVenues || [];
                            wiredVenueUpdate = wiredVenueValidation.updateVenues || [];
                        }
                    }
                }
            }

            // Validate Fabric network removal - ensure switches aren't orphaned
            if (existingNet?.builtIn && wiredDelete.length > 0) {
                await this.networkUtil.validateBuiltInNetworkRemoval(id, wiredDelete, identId, `user:${identId} PATCH /network/v2`);
            }

            if (network?.configuration?.wireless?.passphrases){
                const cleanedEntries = await this.networkUtil.syncMultiPassphraseNetwork(
                this.currentUser.userName!,
                existingNet?.updatedAt ? new Date(existingNet.updatedAt).toISOString() : new Date().toISOString(),
                this.currentUser.identityId,
                existingNet.networkId,
                mergedConfig.wireless.passphrases,
                mergedConfig.wireless?.ssid,
                mergedConfig.wireless?.mpskAuthToken,
            );

                // 4. Write back to mergedConfig
                mergedConfig.wireless.passphrases = cleanedEntries;

            }

            // Update network in database
            const networkObj = {
                networkName: mergedNetwork.networkName,
                configuration: mergedConfig,
                networkServiceType: mergedNetwork.networkServiceType,
                orgId: orgId,
                description: network.description ?? existingNet.description,
                updatedAt: new Date(),
            };

            const allAffectedVenues = [...validVenues, ...venueDelete];

            // Open the transaction now that all validation/planning is complete.
            // Every DB mutation runs inside this tx so a failure rolls back atomically.
            // Kafka/config pushes are dispatched after commit (external side effects
            // must not run if the tx aborts, and they need committed state to be visible).
            const tx = await this.networkRepository.dataSource.beginTransaction({});
            const options = {transaction: tx};

            try {
                await this.networkRepository.updateById(id, networkObj as any, options);
                this.debug(`updateV2ById: NetworkRepo updateById() success`);

                await this.networkUtil.unassignSameNetwork(validVenues, orgId, mergedNetwork.networkName, id, validInfrastructures, identId, this.toString(), options);

                // Wired infrastructure changes
                if (wiredDelete.length > 0) {
                    await this.infraProcessUtil.deleteWiredNetworkAssignments(wiredDelete, id, identId, this.toString(), options);
                }

                if (wiredCreate.length > 0) {
                    await this.removeBuiltInNetworkAssociations(wiredCreate, existingNet.networkServiceType, identId, options);
                    await this.infraProcessUtil.createWiredNetworkAssignments(wiredCreate, id, identId, this.toString(), options);
                }

                if (wiredUpdate.length > 0) {
                    await this.removeBuiltInNetworkAssociations(wiredUpdate, existingNet.networkServiceType, identId, options);
                    await this.infraProcessUtil.updateWiredNetworkAssignments(wiredUpdate, id, identId, this.toString(), options);
                }

                // Wired venue changes (DB only — config push runs post-commit)
                if (wiredVenueDelete.length > 0) {
                    await this.infraProcessUtil.deleteWiredVenueNetworkAssignments(wiredVenueDelete, id, identId, this.toString(), options);
                }

                if (wiredVenueCreate.length > 0) {
                    //await this.removeWiredVenueBuiltInAssociations(wiredVenueCreate, existingNet.networkServiceType, identId, options);
                    await this.infraProcessUtil.createWiredVenueNetworkAssignments(wiredVenueCreate, id, identId, this.toString(), options);
                }

                if (wiredVenueUpdate.length > 0) {
                    //await this.removeWiredVenueBuiltInAssociations(wiredVenueUpdate, existingNet.networkServiceType, identId, options);
                    await this.infraProcessUtil.updateWiredVenueNetworkAssignments(wiredVenueUpdate, id, identId, this.toString(), options);
                }

                // Wireless association changes (split: in-tx DB writes here, push after commit)
                if (venueCreate.length > 0 || infraCreate.length > 0) {
                    await this.infraProcessUtil.createV2NetworkAssociations(infraCreate, venueCreate, id, identId, this.toString(), options);
                }

                if (venueUpdate.length > 0 || infraUpdate.length > 0) {
                    await this.infraProcessUtil.updateV2NetworkAssociations(infraUpdate, venueUpdate, id, identId, this.toString(), options);
                }

                if (venueDelete.length > 0 || infraDelete.length > 0) {
                    await this.infraProcessUtil.deleteV2NetworkAssociations(infraDelete, venueDelete, id, identId, this.toString(), options);
                }

                await tx.commit();
            } catch (err) {
                await tx.rollback();
                throw err;
            }

            // ---------- Post-commit side effects ----------
            // From here on, the DB state is durable; everything below is fire-and-forget
            // Kafka/config push. Failures are logged but cannot roll back DB state — operators
            // can re-trigger config push from the existing tooling if needed.

            if (allAffectedVenues.length > 0) {
                const orgVenueEvent: orgVenueStructure[] = [{orgId: orgId, venues: allAffectedVenues}];
                this.cloudEventUtil.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
            }

            if (venueCreate.length > 0 || infraCreate.length > 0) {
                this.infraProcessUtil.pushV2NetworkConfigs(infraCreate, venueCreate, identId, this.toString())
                    .catch((err: any) => this.error(`updateV2ById: Error in pushV2NetworkConfigs (create): ${Util.stringifyError(err)}`));
            }

            if (venueUpdate.length > 0 || infraUpdate.length > 0 || network.configuration) {
                this.infraProcessUtil.pushV2NetworkConfigs(infraUpdate, venueUpdate, identId, this.toString())
                    .catch((err: any) => this.error(`updateV2ById: Error in pushV2NetworkConfigs (update): ${Util.stringifyError(err)}`));
            }

            if (venueDelete.length > 0 || infraDelete.length > 0) {
                // Delete path passes plain ID arrays; wrap them in the shape pushV2NetworkConfigs expects.
                this.infraProcessUtil.pushV2NetworkConfigs(
                    infraDelete.map((infraItemId: number) => ({infraItemId})),
                    venueDelete.map((venueId: number) => ({venueId})),
                    identId, this.toString()
                ).catch((err: any) => this.error(`updateV2ById: Error in pushV2NetworkConfigs (delete): ${Util.stringifyError(err)}`));
            }

            // Unified config push for all wired paths with deduplication against wireless
            const allWiredInfras = [...wiredCreate, ...wiredUpdate, ...wiredDelete];
            const allWiredVenues = [...wiredVenueCreate, ...wiredVenueUpdate, ...wiredVenueDelete];
            if (allWiredInfras.length > 0 || allWiredVenues.length > 0) {
                this.infraProcessUtil.pushWiredInfraConfigs({
                    wiredInfras: allWiredInfras,
                    wiredVenues: allWiredVenues,
                    wirelessInfraIds: [...infraCreate, ...infraUpdate, ...infraDelete].map((i: any) => i?.infraItemId ?? i).filter(Boolean),
                    wirelessVenueIds: [...venueCreate, ...venueUpdate, ...venueDelete].map((v: any) => v?.venueId ?? v).filter(Boolean),
                    identityId: identId,
                    logPrefix: this.toString()
                }).catch((err: any) => this.error(`updateV2ById: Error in pushWiredInfraConfigs: ${Util.stringifyError(err)}`));
            }

            this.infraProcessUtil.pushBuiltInMgmtVlanIfChanged(existingNet, mergedConfig, identId, this.toString());

            this.response.status(200);
            if (existingNet.networkServiceType == 'PERSONAL_AREA_NETWORK' && existingNet?.configuration?.wireless?.ssid && networkObj?.configuration?.wireless?.ssid && (existingNet?.configuration?.wireless?.ssid !== networkObj?.configuration?.wireless?.ssid)) {

                this.producer.send(KAFKA.TOPIC.NETWORK_TOPIC, this.currentUser.identityId,
                    [{
                        value: JSON.stringify({
                            id: this.currentUser.identityId,
                            message: {
                                category: KAFKA.CATEGORY.UPDATE_NETWORK,
                                data: {networkId: id, ssid: networkObj.configuration.wireless.ssid}
                            }
                        })
                    }]).catch((err: any) => this.error(`updateV2ById: Error sending PAN SSID-change Kafka event: ${Util.stringifyError(err)}`));
            }
            // Fetch and return updated network
            const updatedNetworkData = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true},
            });

            this.debug(`updateV2ById: Returning updated network: ${JSON.stringify(updatedNetworkData)}`);
            this.info(`updateV2ById: network ${id} updated successfully`);

            return updatedNetworkData as any;

        } catch (err) {
            this.error(`updateV2ById: Error in update v2: ${Util.stringifyError(err)}`);
            Util.throwInternalError(err);
        }
    }


    @get("/v1/network/{id}", {
        responses: {
            '200': {
                description: "Network model instance",
                content: {
                    "application/json": {
                        schema: getModelSchemaRef(Network, {includeRelations: true}),
                    },
                },
            },
        },
        summary: "Retrieve a network by ID (V1 Legacy)",
        description: `Retrieves a single network by ID with related venue and infrastructure attachments. Filters returned attachments based on user's venue-level permissions.

**Key Validations:**
- Network existence and active status
- Organization validity and permissions
- Venue-level permission filtering for attachments

**Path Parameters:**
- \`id\`: Network ID

**Query Parameters:**
- \`orgId\`: Organization ID (required)

**Response:**
- Returns network object with relations:
  - \`hasVenues\`: Array of attached venue objects
  - \`hasInfrastructures\`: Array of attached infrastructure objects
- Filters venues/infrastructures based on user's venue-level access when user's permissionId matches network's orgId
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findById(
        @param(networkIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<Network | null | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params=> id: ${id} orgId: ${orgId}`
            );
            var response = await this.readerNetworkRepository.findOne({
                where: {networkId: id, isActive: true, orgId: orgId},
                include: [{relation: "hasVenues"}, {relation: "hasInfrastructures"}],
            });
            this.debug(
                `NetworkId ${id} db response: ${JSON.stringify(
                    response
                )}`
            );

            if (!response) {
                this.error(
                    `InfraItemId: ${id} Error: No network ${id} found`
                );

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            } else {
                const validateOrg = await this.orgUtil.verifyParent(orgId);
                this.debug(
                    `ValidateOrg result: ${validateOrg}`
                );
                if (!validateOrg) {
                    this.error(
                        `Error: ${ErrorMessage.INVALID_ORGANIZATION
                        }`
                    );

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }

                if (this.currentUser.permissionId == response.orgId && response.hasVenues) {
                    var allowedVenues = [] as any;
                    response.hasVenues.map((venue: any) => {
                        try {
                            this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: orgId});
                            allowedVenues.push(venue);
                        } catch (error) {
                            this.error(
                                `Venue Permission : ${JSON.stringify(
                                    venue
                                )}`
                            );
                        }
                    })

                    response.hasVenues = allowedVenues;

                }

                if (this.currentUser.permissionId == response.orgId && response.hasInfrastructures) {
                    var allowedInfras = [] as any;
                    response.hasInfrastructures.map((infra: any) => {
                        try {
                            this.orgUtil.verifyVenueLevel({venueId: infra.venueId, sessionId: orgId});
                            allowedInfras.push(infra);
                        } catch (error) {
                            this.error(
                                `Infra Permission : ${JSON.stringify(infra)}`
                            );
                        }
                    })

                    response.hasInfrastructures = allowedInfras;

                }

                this.info(
                    `Returning response: ${JSON.stringify(
                        response
                    )}`
                );
                return response;
            }
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @patch("/v1/network/{id}", {
        responses: {
            '200': {
                description: "Network model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkResponse",
                            description: "Network Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkProperty, [
                                    "venueId",
                                    "venueIdDelete",
                                    "infrastructures",
                                    "infrastructureIdDelete",
                                    "venueCount",
                                    "infrastructureCount",
                                ]),
                                notValidVenues: {
                                    type: "array",
                                    items: {
                                        type: "string",
                                    },
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Partially update a network (V1 Legacy)",
        description: `Partially updates an existing network using PATCH semantics. Allows updating network metadata, configuration, and venue/infrastructure attachments.

**Key Validations:**
- Network existence and ownership validation
- Organization validity and permissions
- Configuration deep merge validation
- Passpoint capability validation

**Path Parameters:**
- \`id\`: Network ID to update

**Request Body (all optional):**
- \`networkName\`: Network name (also updates \`configuration.name\`)
- \`description\`: Network description (also updates \`configuration.description\`)
- \`configuration\`: Partial configuration object (deep merged with existing)
- \`venueId\`: Array of venue IDs to attach (replaces existing if provided)
- \`venueIdDelete\`: Array of venue IDs to detach
- \`infrastructures\`: Array of infrastructure IDs to attach (replaces existing if provided)
- \`infrastructureIdDelete\`: Array of infrastructure IDs to detach

**Auto-populated Fields:**
- \`description\`: Falls back to existing if not provided
- \`configuration\`: Deep merged with existing configuration
- \`configuration.description\`: Synced with top-level \`description\`
- \`allowedMacs\`: Removed if \`clientIsolation\` changed to 'OFF'

**Behavior:**
- Deep merges \`configuration\` with existing values
- If \`networkName\` provided, syncs to \`configuration.name\`
- If \`configuration.name\` provided, syncs to top-level \`networkName\`
- Automatically removes \`allowedMacs\` when client isolation mode changes to 'OFF'
- Filters out infrastructure IDs in \`infrastructureIdDelete\` if entire venue is attached
- Calls \`updateNetworkProcess\` to handle all attachment changes and config pushes

**Response:**
- Returns updated network object
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async updateById(
        @param(networkIdPathProperty) id: number,
        @requestBody({
            description: "Updating a Network",
            content: {
                "application/json": {
                    schema: {
                        title: "NetworkResponse",
                        description: "Network Response",
                        type: "object",
                        additionalProperties: false,
                        properties: {
                            ...Util._objectWithProperties(networkProperty, [
                                "networkName",
                                "description",
                                "venueId",
                                "venueIdDelete",
                                "infrastructures",
                                "infrastructureIdDelete"
                            ]), configuration: configurationPatchProperty
                        } as SchemaObject,
                    },
                },
            },
        })
        network: any
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Request Body network: ${JSON.stringify(
                    network
                )}`
            );

            const netObj: any = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true},
                include: [{relation: "hasVenues"}],
            });
            this.debug(
                `netObj: ${JSON.stringify(
                    netObj
                )}`
            );
            if (!netObj) {
                this.error(
                    `Error: ${ErrorMessage.NETWORK_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            } else {

                const validateOrg = await this.orgUtil.verifyParent(netObj.orgId, true);
                this.debug(
                    `ValidateOrg result: ${validateOrg}`
                );
                if (!validateOrg) {
                    this.error(
                        `Error: ${ErrorMessage.INVALID_ORGANIZATION
                        }`
                    );

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }
                this.orgUtil.verifyVenueLevel({sessionId: netObj.orgId});


                if (network.networkName) {
                    if (network.configuration) {
                        network.configuration.name = network.networkName;
                    } else {
                        network = {...network, "configuration": {"name": network.networkName}};
                    }
                } else if (network?.configuration?.name) {
                    network.networkName = network.configuration.name;
                }


                if (!network.hasOwnProperty("description")) {
                    network.description = netObj.description;
                }

                if (!network.hasOwnProperty("configuration")) {
                    network.configuration = netObj.configuration;
                }

                network.configuration.description = network.description;

                // remove allowedMacs if client isolation mode is changed
                if (network.configuration.clientIsolation != undefined && network.configuration.allowedMacs == undefined && network.configuration.clientIsolation == 'OFF') {
                    let allowedMacs: any = netObj.configuration.allowedMacs;
                    if (allowedMacs != undefined && allowedMacs?.length > 0) {
                        let newConfig: any = netObj.configuration;
                        delete newConfig.allowedMacs;
                        await this.networkRepository.updateById(id, {configuration: newConfig});
                        netObj.configuration = newConfig;
                    }
                }

                var cloneConfiguration = _.cloneDeep(netObj.configuration);

                var newConfiguration = await this.infraProcessUtil.mergeDeep(cloneConfiguration, network.configuration, identId, this.toString());

                // Validate passpoint capabilities with merged config
                await this.validatePasspointCapabilities(netObj.orgId, {wireless: newConfiguration}, identId);

                var networkObj: any = {
                    networkId: id,
                    networkName: newConfiguration.name,
                    description: network.description,
                    networkTypeId: netObj.networkTypeId,
                    configuration: newConfiguration,
                    orgId: netObj.orgId,
                }

                await this.networkUtil.validateNetworkRequest(networkObj, identId, this.toString());

                this.info(
                    `venueId: ${JSON.stringify(network.venueId)} pass in request`
                );

                if (!network.hasOwnProperty("venueId") || (network?.venueId && network?.venueId.length == 0)) {


                    let alreadyAttachedVenues: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
                    alreadyAttachedVenues = alreadyAttachedVenues.map((venue: any) => venue.venueId);

                    networkObj.venueId = network?.venueId ? network.venueId : alreadyAttachedVenues;

                } else {
                    networkObj.venueId = network.venueId;
                }

                this.info(
                    `infrastructures: ${JSON.stringify(network.infrastructures)} pass in request`
                );

                if (!network.hasOwnProperty("infrastructures") || (network?.infrastructures && network?.infrastructures.length == 0)) {

                    let alreadyAttachedInfras: any = await this.infraNetworkRepository.find({where: {networkId: id}});
                    alreadyAttachedInfras = alreadyAttachedInfras.map((infra: any) => infra.infraItemId);

                    networkObj.infrastructures = network?.infrastructures ? network.infrastructures : alreadyAttachedInfras;
                } else {
                    networkObj.infrastructures = network.infrastructures
                }


                networkObj.infrastructureIdDelete = network?.infrastructureIdDelete ? network.infrastructureIdDelete : [];
                networkObj.venueIdDelete = network?.venueIdDelete ? network.venueIdDelete : [];

                // check added to fix the case where network is applied for whole venue
                if (networkObj.infrastructureIdDelete?.length > 0) {
                    let infrasToBeDeleted = networkObj.infrastructureIdDelete;
                    for (let i = 0; i < infrasToBeDeleted?.length; i++) {
                        let infraNetwork = await this.infraNetworkRepository.find({where: {networkId: id, infraItemId: infrasToBeDeleted[i]}})
                        if (infraNetwork?.length == 0) {
                            let infraVenue = await this.infrastructureRepository.execute(`select array_agg(infra_item_id) as infras, min(venue_id) as venue from "Infrastructure" where is_active = true and infra_item_id != $1 and venue_id in (select venue_id from "Infrastructure" where is_active = true and infra_item_id = $2)`, [infrasToBeDeleted[i], infrasToBeDeleted[i]]);
                            if (infraVenue[0]?.venue) {networkObj.venueIdDelete.push(infraVenue[0].venue);}
                            if (infraVenue[0]?.infras) {networkObj.infrastructures = [...networkObj.infrastructures, ...infraVenue[0].infras]}
                        }
                    }
                }

                this.info(
                    `new Network obj: ${JSON.stringify(networkObj)} for update network`
                );

                var response = await this.updateNetworkProcess(id, networkObj, netObj.configuration, identId);


                return response;
            }

        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(e)}`
            );
            Util.throwInternalError(e);
        }
    }

    @put("/v1/network/{id}", {
        responses: {
            '200': {
                description: "Network model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkResponse",
                            description: "Network Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkProperty, [
                                    "venueId",
                                    "venueIdDelete",
                                    "infrastructures",
                                    "infrastructureIdDelete",
                                    "venueCount",
                                    "infrastructureCount",
                                ]),
                                notValidVenues: {
                                    type: "array",
                                    items: {
                                        type: "string",
                                    },
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Fully replace a network (V1 Legacy)",
        description: `Fully replaces an existing network using PUT semantics. All fields must be provided in the request body, and existing values are completely replaced.

**Key Validations:**
- Network existence and ownership
- Organization validity and permissions
- Prevents \`networkTypeId\` changes
- Complete network configuration validation

**Path Parameters:**
- \`id\`: Network ID to replace

**Required Fields:**
- \`networkName\`: Network name
- \`networkTypeId\`: Network type (must match existing network's type)
- \`configuration\`: Complete configuration object
- \`venueId\`: Array of venue IDs to attach
- \`orgId\`: Organization ID (must match existing network's orgId)
- \`venueIdDelete\`: Array of venue IDs to detach
- \`infrastructures\`: Array of infrastructure IDs to attach
- \`infrastructureIdDelete\`: Array of infrastructure IDs to detach

**Behavior:**
- Validates that \`networkTypeId\` matches existing network (cannot be changed)
- Validates complete network configuration against schema
- Calls \`updateNetworkProcess\` to handle all changes atomically
- Completely replaces attachments based on provided arrays

**Response:**
- Returns updated network object
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: NetworkTypeId mismatch or validation failure
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async replaceById(
        @param(networkIdPathProperty) id: number,
        @requestBody({
            description: "Updating a Network",
            content: {
                "application/json": {
                    schema: {
                        title: "NetworkResponse",
                        description: "Network Response",
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "networkName",
                            "networkTypeId",
                            "configuration",
                            "venueId",
                            "orgId",
                            "venueIdDelete",
                            "infrastructures",
                            "infrastructureIdDelete"
                        ],
                        properties: Util._objectWithProperties(networkProperty, [
                            "networkName",
                            "networkTypeId",
                            "configuration",
                            "venueId",
                            "orgId",
                            "venueIdDelete",
                            "infrastructures",
                            "infrastructureIdDelete"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        network: any
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Request Body network: ${JSON.stringify(
                    network
                )}`
            );

            let validateNetwork:any = _.cloneDeep(network);
            validateNetwork.networkId = id;

            await this.networkUtil.validateNetworkRequest(validateNetwork, identId, this.toString());

            const netObj = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true, orgId: network.orgId},
                include: [{relation: "hasVenues"}],
            });
            this.debug(
                `netObj: ${JSON.stringify(
                    netObj
                )}`
            );
            if (!netObj) {
                this.error(
                    `Error: ${ErrorMessage.NETWORK_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            } else if (netObj.networkTypeId != network.networkTypeId) {
                this.error(
                    `Error: ${ErrorMessage.NETWORK_TYPE_CANNOT_CHANGE
                    }`
                );



                Util.throwCustomError(
                    403,

                    ErrorMessage.NETWORK_TYPE_CANNOT_CHANGE,

                    ErrorCode.NETWORK_TYPE_CANNOT_CHANGE
                );
            }
            const validateOrg = await this.orgUtil.verifyParent(network.orgId, true);
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }
            this.orgUtil.verifyVenueLevel({sessionId: network.orgId});


            var response = await this.updateNetworkProcess(id, network, netObj?.configuration, identId);

            return response;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(e)}`
            );
            Util.throwInternalError(e);
        }
    }

    @del("/v1/network/{id}", {
        responses: {
            '204': {
                description: "Network DELETE success",
            },
        },
        summary: "Delete a network (V1 Legacy)",
        description: `Soft deletes a network by setting \`isActive\` to false. Removes all venue and infrastructure attachments and triggers configuration updates on affected devices.

**Key Validations:**
- Network existence and active status
- Organization validity and permissions
- Prevents deletion of built-in networks

**Path Parameters:**
- \`id\`: Network ID to delete

**Behavior:**
- Sets \`isActive\` to false (soft delete)
- Emits Kafka event for PAN network deletion
- Emits venue events for all attached venues
- Calls \`deleteNetworkFromVenue\` utility to remove venue associations
- Calls \`deleteNetworkProcess\` to trigger config push to all affected infrastructure
- Does not physically delete database records, only marks as inactive

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Attempt to delete built-in network
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async deleteById(@param(networkIdPathProperty) id: number): Promise<void> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => network id: ${id}`
            );
            var net: any = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true},
            });
            this.debug(
                `NetworkRepo findOne net: ${JSON.stringify(
                    net
                )}`
            );
            if (!net) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.NETWORK_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            if (net?.builtIn) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.BUILT_IN_NETWORK_DELETE}`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.BUILT_IN_NETWORK_DELETE,
                    ErrorCode.BUILT_IN_NETWORK_DELETE
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                net?.orgId ? net.orgId : -1, true
            );
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }


            var venuesAttached: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
            if (venuesAttached.length == 0) {
                this.orgUtil.verifyVenueLevel({sessionId: net.orgId});
            }
            venuesAttached = venuesAttached.map((venue: any) => {
                try {
                    this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: net.orgId});
                    return venue.venueId
                } catch (error) {

                    Util.throwCustomError(
                        403,
                        ErrorMessage.NETWORK_PERMISSION,
                        ErrorCode.NETWORK_PERMISSION
                    );
                }
            });


            this.debug(
                `Attached Venue: ${JSON.stringify(venuesAttached)}`
            );

            var infrasAttached: any = await this.infraNetworkRepository.find({where: {networkId: id}});
            infrasAttached = infrasAttached.map((infra: any) => infra.infraItemId);

            this.debug(
                `Attached Infras: ${JSON.stringify(infrasAttached)}`
            );

            await this.networkRepository.updateById(id, {isActive: false});
            if (net.networkServiceType == 'PERSONAL_AREA_NETWORK') {
                await this.producer.send(KAFKA.TOPIC.NETWORK_TOPIC, this.currentUser.identityId,
                    [{
                        value: JSON.stringify({
                            id: this.currentUser.identityId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_NETWORK,
                                data: {networkId: id}
                            }
                        })
                    }])
            }
            if (venuesAttached.length > 0) {
                const orgVenueEvent: orgVenueStructure[] = [{
                    orgId: net.orgId,
                    venues: venuesAttached
                }]
                this.cloudEventUtil.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
            }
            this.debug(
                `networkUtil deleteNetworkFromVenue Success!!`
            );
            this.info(
                `network ${id} updated isActive: false success!!`
            );

            this.infraProcessUtil.deleteNetworkProcess(infrasAttached, venuesAttached, id, identId, this.toString());
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @del("/v2/network/{id}", {
        responses: {
            '204': {
                description: "Network V2 DELETE success",
            },
        },
        summary: "Delete a network with wired and wireless attachments",
        description: `Soft deletes a network by setting \`isActive\` to false. Removes all wireless venue/infrastructure attachments and wired infrastructure/venue port mappings, then triggers configuration updates on affected devices.

**Key Validations:**
- Network existence and active status
- Organization validity and permissions
- Prevents deletion of built-in networks

**Path Parameters:**
- \`id\`: Network ID to delete

**Query Parameters:**
- \`orgId\`: Organization ID (required)

**Behavior:**
- Sets \`isActive\` to false (soft delete)
- Fetches all wireless venue and infrastructure attachments
- Fetches all wired infrastructure port mappings
- Fetches all wired venue port mappings
- Removes all wireless attachments from \`AttachedNetwork\` and \`InfraNetwork\` tables
- Removes all wired port mappings from \`WiredPortNetworkMapping\` and \`VenueNetworkPortMapping\` tables
- Emits Kafka event for PAN network deletion
- Emits venue events for all affected venues
- Triggers \`deleteNetworkProcess\` for wireless infrastructure config push
- Triggers \`deleteWiredNetworkAssignments\` for wired infrastructure config push
- Triggers \`deleteWiredVenueNetworkAssignments\` for wired venue config push
- Unified \`pushWiredInfraConfigs\` call deduplicates wireless and wired infrastructure

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Attempt to delete built-in network
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async deleteV2ById(
        @param(networkIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<void> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`deleteV2ById: Params => network id: ${id} orgId: ${orgId}`);

            const net: any = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true, orgId: orgId},
            });

            this.debug(`deleteV2ById: NetworkRepo findOne net: ${JSON.stringify(net)}`);

            if (!net) {
                this.error(`deleteV2ById: networkId: ${id} Error: ${ErrorMessage.NETWORK_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            if (net?.builtIn) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.BUILT_IN_NETWORK_DELETE}`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.BUILT_IN_NETWORK_DELETE,
                    ErrorCode.BUILT_IN_NETWORK_DELETE
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                orgId, true
            );

            this.debug(`deleteV2ById: ValidateOrg result: ${validateOrg}`);

            if (!validateOrg) {
                this.error(`deleteV2ById: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            // Collect v2 venue attachments (with bands)
            let venuesAttached: any = await this.attachedNetworkRepository.find({where: {networkId: id}});

            if (venuesAttached.length == 0) {
                this.orgUtil.verifyVenueLevel({sessionId: orgId});
            }

            venuesAttached = venuesAttached.map((venue: any) => {
                try {
                    this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: orgId});
                    return venue.venueId
                } catch (error) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.NETWORK_PERMISSION,
                        ErrorCode.NETWORK_PERMISSION
                    );
                }
            });

            this.debug(`deleteV2ById: Attached Venue: ${JSON.stringify(venuesAttached)}`);

            // Collect v2 infra attachments (with bands)
            let infrasAttached: any = await this.infraNetworkRepository.find({where: {networkId: id}});
            infrasAttached = infrasAttached.map((infra: any) => infra.infraItemId);

            this.debug(`deleteV2ById: Attached Infras: ${JSON.stringify(infrasAttached)}`);

            // Fetch wired port mappings for deletion
            const existingWiredMappings = await this.infrastructureRepository.execute(
                `SELECT wpnm.infra_item_id, array_agg(wpnm.port_id) as port_ids
                FROM public."WiredPortNetworkMapping" wpnm
                WHERE wpnm.network_id = $1
                GROUP BY wpnm.infra_item_id`,
                [id]
            );

            const wiredDelete = existingWiredMappings.map((mapping: any) => ({
                infraItemId: mapping.infra_item_id,
                portIds: mapping.port_ids || []
            }));

            this.debug(`deleteV2ById: Wired port mappings to delete: ${JSON.stringify(wiredDelete)}`);

            // Fetch venue wired port mappings for deletion
            const existingVenueWiredMappings = await this.infrastructureRepository.execute(
                `SELECT vnpm.venue_id, vnpm.infra_type_id, array_agg(vnpm.port_id) as port_ids
                 FROM public."VenueNetworkPortMapping" vnpm
                 WHERE vnpm.network_id = $1
                 GROUP BY vnpm.venue_id, vnpm.infra_type_id`,
                [id]
            );

            const venueWiredDelete = existingVenueWiredMappings.map((mapping: any) => ({
                venueId: mapping.venue_id,
                infraTypeId: mapping.infra_type_id,
                portIds: mapping.port_ids || []
            }));

            this.debug(`deleteV2ById: Venue wired port mappings to delete: ${JSON.stringify(venueWiredDelete)}`);

            // Soft-delete network
            await this.networkRepository.updateById(id, {isActive: false});

            // Emit venue events
            if (venuesAttached.length > 0) {
                const orgVenueEvent: orgVenueStructure[] = [{
                    orgId: net.orgId,
                    venues: venuesAttached
                }]
                this.cloudEventUtil.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
            }
            if (net.networkServiceType == 'PERSONAL_AREA_NETWORK') {
                await this.producer.send(KAFKA.TOPIC.NETWORK_TOPIC, this.currentUser.identityId,
                    [{
                        value: JSON.stringify({
                            id: this.currentUser.identityId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_NETWORK,
                                data: {networkId: id}
                            }
                        })
                    }])
            }

            this.debug(`deleteV2ById: network ${id} updated isActive: false success`);

            // Trigger v2 delete process (uses same process util for now)
            this.infraProcessUtil.deleteNetworkProcess(infrasAttached, venuesAttached, id, identId, this.toString());

            // Await wired mapping deletions before pushing config to avoid race condition
            // where config builder reads stale port mappings
            (async () => {
                try {
                    await Promise.all([
                        this.infraProcessUtil.deleteWiredNetworkAssignments(wiredDelete, id, identId, this.toString()),
                        this.infraProcessUtil.deleteWiredVenueNetworkAssignments(venueWiredDelete, id, identId, this.toString()),
                    ]);

                    // Unified config push for all wired paths with deduplication against wireless
                    if (wiredDelete.length > 0 || venueWiredDelete.length > 0) {
                        this.infraProcessUtil.pushWiredInfraConfigs({
                            wiredInfras: wiredDelete,
                            wiredVenues: venueWiredDelete,
                            wirelessInfraIds: (infrasAttached || []).filter(Boolean),
                            wirelessVenueIds: (venuesAttached || []).filter(Boolean),
                            identityId: identId,
                            logPrefix: this.toString()
                        });
                    }
                } catch (err) {
                    this.error(`deleteV2ById: Error in wired cleanup for network ${id}: ${Util.stringifyError(err)}`);
                }
            })();

            this.info(`deleteV2ById: network ${id} deleted successfully`);
        } catch (e) {
            this.error(`deleteV2ById: Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v2/network/{id}", {
        responses: {
            '200': {
                description: "Network model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "NetworkResponse",
                            description: "Network Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(networkV2Property, [])
                            },
                        },
                    },
                },
            },
        },
        summary: "Retrieve a network with wired/wireless attachments",
        description: `Retrieves a single network by ID with comprehensive attachment information including wireless venues, wireless infrastructure, wired infrastructure ports, and wired venue ports.

**Key Validations:**
- Network existence and active status
- Organization validity and permissions
- Venue-level access filtering for attachments

**Path Parameters:**
- \`id\`: Network ID

**Query Parameters:**
- \`orgId\`: Organization ID (required)

**Response:**
- Returns network object with:
  - \`wirelessVenues\`: Array of attached venues with \`venueId\` and \`bands\` (e.g., ["2.4GHz", "5GHz"])
  - \`wirelessInfrastructure\`: Array of attached infrastructure with \`infraItemId\` and \`bands\`
  - \`wiredInfrastructure\`: Array of wired infrastructure with \`infraItemId\` and \`portIds\`
  - \`wiredVenues\`: Array of wired venues with \`venueId\` and \`infraTypes\` containing \`infraTypeId\` and \`portIds\`
  - \`venueCount\`: Total count of attached venues (wireless + wired)
  - \`infrastructureCount\`: Total count of attached infrastructure (wireless + wired)
- Filters attachments based on user's venue-level permissions when \`permissionId\` matches network's \`orgId\`
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findByIdV2(
        @param(networkIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<Network | null | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params=> id: ${id} orgId: ${orgId}`
            );
            var response: any = await this.readerNetworkRepository.findOne({
                where: {networkId: id, isActive: true, orgId: orgId}
            });
            this.debug(
                `NetworkId ${id} db response: ${JSON.stringify(
                    response
                )}`
            );

            if (!response) {
                this.error(
                    `InfraItemId: ${id} Error: No network ${id} found`
                );

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            } else {
                const validateOrg = await this.orgUtil.verifyParent(orgId);
                this.debug(
                    `ValidateOrg result: ${validateOrg}`
                );
                if (!validateOrg) {
                    this.error(
                        `Error: ${ErrorMessage.INVALID_ORGANIZATION
                        }`
                    );

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }

                var venuesData = await this.attachedNetworkRepository.find({where: {networkId: id}});
                this.debug(
                    `Attached Venues: ${JSON.stringify(
                        venuesData
                    )}`
                );

                var infrastructuresData = await this.infraNetworkRepository.find({where: {networkId: id}});
                this.debug(
                    `Attached Infrastructures: ${JSON.stringify(
                        infrastructuresData
                    )}`
                );

                var wiredPortData = await this.wiredPortNetworkMappingRepository.find({where: {networkId: id}});
                this.debug(
                    `Attached Wired Ports: ${JSON.stringify(
                        wiredPortData
                    )}`
                );

                var wiredVenuePortData = await this.venueNetworkPortMappingRepository.find({where: {networkId: id}});
                this.debug(
                    `Attached Wired Venue Ports: ${JSON.stringify(
                        wiredVenuePortData
                    )}`
                );

                var allowedVenues = [] as any;
                venuesData.map((venue: any) => {
                    try {
                        this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: orgId});
                        allowedVenues.push({venueId: venue.venueId, bands: venue.bands});
                    } catch (error) {
                        this.error(
                            `Venue Permission : ${JSON.stringify(
                                venue
                            )}`
                        );
                    }
                })

                var allowedInfras = [] as any;
                infrastructuresData.map((infra: any) => {
                    try {
                        this.orgUtil.verifyVenueLevel({venueId: infra.venueId, sessionId: orgId});
                        allowedInfras.push({infraItemId: infra.infraItemId, bands: infra.bands});
                    } catch (error) {
                        this.error(
                            `Infra Permission : ${JSON.stringify(infra)}`
                        );
                    }
                })

                var allowedWiredInfras = [] as any;
                var infraPortMap = {} as any;
                wiredPortData.map((wiredPort: any) => {
                    if (!infraPortMap.hasOwnProperty(wiredPort.infraItemId)) {
                        infraPortMap[wiredPort.infraItemId] = [];
                    }
                    infraPortMap[wiredPort.infraItemId].push(wiredPort.portId);
                })

                for (const infraId in infraPortMap) {
                    allowedWiredInfras.push({infraItemId: infraId, portIds: infraPortMap[infraId]});
                }

                // Build wiredVenues from VenueNetworkPortMapping data
                var allowedWiredVenues = [] as any;
                var venueInfraTypePortMap = {} as any;
                wiredVenuePortData.map((mapping: any) => {
                    const key = `${mapping.venueId}`;
                    if (!venueInfraTypePortMap[key]) {
                        venueInfraTypePortMap[key] = {venueId: mapping.venueId, infraTypes: {} as any};
                    }
                    const infraTypeKey = `${mapping.infraTypeId}`;
                    if (!venueInfraTypePortMap[key].infraTypes[infraTypeKey]) {
                        venueInfraTypePortMap[key].infraTypes[infraTypeKey] = {infraTypeId: mapping.infraTypeId, portIds: []};
                    }
                    venueInfraTypePortMap[key].infraTypes[infraTypeKey].portIds.push(mapping.portId);
                })

                for (const venueKey in venueInfraTypePortMap) {
                    const entry = venueInfraTypePortMap[venueKey];
                    allowedWiredVenues.push({
                        venueId: entry.venueId,
                        infraTypes: Object.values(entry.infraTypes)
                    });
                }

                let responseObj = {...response} as any;

                responseObj["wirelessVenues"] = allowedVenues;
                responseObj["wiredInfrastructure"] = allowedWiredInfras;
                responseObj["wiredVenues"] = allowedWiredVenues;

                responseObj["wirelessInfrastructure"] = allowedInfras;

                // Dynamically generate autoVlan for built-in networks
                if (response.builtIn && response.configuration?.general) {
                    const autoVlan = await this.networkUtil.generateAutoVlanForBuiltIn(
                        orgId,
                        response.networkServiceType,
                        identId,
                        `/v2/network/${id}`
                    );
                    responseObj.configuration.general.autoTaggedVlan = autoVlan;
                }

                this.info(
                    `Returning response: ${JSON.stringify(
                        responseObj
                    )}`
                );
                return responseObj;
            }
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @get("/v1/network/venue/{venueId}", {
        responses: {
            '200': {
                description: "Array of Network model instances",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(networkProperty, [
                                        "venueId",
                                        "venueIdDelete",
                                        "configuration",
                                        "venueCount",
                                        "infrastructureCount",
                                    ]),
                                    configuration: {type: "object"},
                                    venueCount: {type: "integer"},
                                    infraCount: {type: "integer"}
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "List networks for a venue (V1 Legacy)",
        description: `Retrieves all active networks attached to a specific venue or recursively to its children venues. Supports pagination, filtering, sorting, and column selection.

**Key Validations:**
- Venue existence and active status
- Organization validity and venue-level permissions

**Path Parameters:**
- \`venueId\`: Venue ID to query networks for

**Query Parameters:**
- \`venueIds\`: Comma-separated venue IDs to filter (overrides path parameter if provided)
- \`offset\`: Pagination offset (default: 0)
- \`limit\`: Pagination limit (default: 25)
- \`search\`: Search term for network name (fuzzy match)
- \`order\`: Sort order ('asc' or 'desc', default: 'desc')
- \`orderBy\`: Field to sort by (default: 'networkName')
- \`children\`: Include child venues (default: true)
- \`networkType\`: Filter by network type name (e.g., 'open', 'psk')
- \`bandType\`: Filter by band type (e.g., '2.4GHz', '5GHz')
- \`columns\`: Comma-separated list of columns to return (default: all)

**Behavior:**
- If \`children=true\`, recursively fetches networks from all descendant venues
- Aggregates \`venueCount\` and \`infraCount\` for each network
- Uses network flat grid service to apply filters and sorting
- Returns reduced fields if \`columns\` parameter specifies subset

**Response:**
- Returns array of network objects with:
  - Network metadata (\`networkId\`, \`networkName\`, \`description\`, etc.)
  - \`configuration\`: Network configuration object
  - \`venueCount\`: Number of venues attached
  - \`infraCount\`: Number of infrastructure items attached
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient venue permissions
- \`404\`: Venue not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findNetworkByVenue(
        @param(venueIdPathProperty) id: number,
        @param(venueIdFilter) venueIds: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchNetworkProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByProperty) orderBy: string,
        @param(childrenQueryProperty) children: boolean,
        @param(networkTypeQueryProperty) networkType: string,
        @param(bandTypeQueryProperty) bandType: string,
        @param(networkVenueColumnProperty) columns: string,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => venue id: ${id}`
            );
            search = search ? search.trim().toLowerCase() : search

            columns = columns ?? 'Type, Bands, Venue, Infrastructure';
            columns = Util.toArray(columns ? columns?.trim() : '', false);

            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
            children = children ? children : false;

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;

            const ven = await this.venueRepository.findOne({
                where: {venueId: id, isActive: true},
            });

            if (!ven) {
                this.error(
                    `Error: venue ${id} : ${ErrorMessage.VENUE_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    `${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                ven?.orgId ? ven.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({venueId: id, sessionId: ven?.orgId});
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var {venuelist, proceed} = this.getVenueList({venueId: id, children: ven?.children!, venueIds: venueIds, includeChildren: children})

            if (!proceed) {
                return [];
            }

            return this.networkFlatGrid.getVenueNetworks({orgId: ven?.orgId, venueId: id, venuelist, search, offset, limit, order, orderBy, networkType, bandType, columns, networkServiceType: 'LEGACY', filter: 'all'})

        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @get("/v2/network/venue/{venueId}", {
        responses: {
            '200': {
                description: "Array of Network model instances",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(networkProperty, [
                                        "venueId",
                                        "venueIdDelete",
                                        "configuration",
                                        "venueCount",
                                        "infrastructureCount",
                                    ]),
                                    configuration: {type: "object"},
                                    venueCount: {type: "integer"},
                                    infraCount: {type: "integer"}
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "List networks for a venue with filtering (V2)",
        description: `Retrieves all active networks attached to a specific venue using the V2 flat grid service. Supports advanced filtering, pagination, sorting, and column selection with quick filter presets.

**Path Parameters:**
- \`venueId\`: Venue ID to query networks for

**Query Parameters:**
- \`filter\`: Quick filter preset (e.g., 'all', 'wireless', 'wired', default: schema default)
- \`venueIds\`: Comma-separated venue IDs to filter (overrides path parameter if provided)
- \`offset\`: Pagination offset (default: 0)
- \`limit\`: Pagination limit (default: 25)
- \`search\`: Search term for network name (case-insensitive, trimmed)
- \`order\`: Sort order ('asc' or 'desc', default: 'desc')
- \`orderBy\`: Field to sort by (default: schema default)
- \`children\`: Include child venues (default: false)
- \`networkType\`: Filter by network service type (e.g., 'ACCESS', 'FABRIC', 'AP_UPLINK')
- \`columns\`: Comma-separated list of columns to return (default: 'Type, Venue, Infrastructure, VenueNames, AppliedTo, WirelessAuth')

**Behavior:**
- Uses network flat grid service for optimized querying
- If \`children=true\`, recursively includes networks from descendant venues
- Returns empty array if venue list resolution fails
- Applies column filtering to reduce response payload

**Response:**
- Returns array of network objects with selected columns
- Includes \`venueCount\` and \`infraCount\` aggregations
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient venue permissions
- \`404\`: Venue not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findNetworkByVenuev2(
        @param(networkQuickFilterProperty) filter: string,
        @param(venueIdPathProperty) id: number,
        @param(venueIdFilter) venueIds: string,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchNetworkProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByProperty) orderBy: string,
        @param(childrenQueryProperty) children: boolean,
        @param(networkTypeQueryProperty) networkType: string,
        @param(networkVenueColumnProperty) columns: string,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => venue id: ${id}`
            );
            search = search ? search.trim().toLowerCase() : search

            filter = filter ?? networkQuickFilterProperty.schema.default;
            columns = columns ?? 'Type, Venue, Infrastructure,VenueNames,AppliedTo,WirelessAuth';
            columns = Util.toArray(columns ? columns?.trim() : '', false);

            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
            children = children ? children : false;

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;

            const ven = await this.venueRepository.findOne({
                where: {venueId: id, isActive: true},
            });

            if (!ven) {
                this.error(
                    `Error: venue ${id} : ${ErrorMessage.VENUE_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    `${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                ven?.orgId ? ven.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({venueId: id, sessionId: ven?.orgId});
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var {venuelist, proceed} = this.getVenueList({venueId: id, children: ven?.children!, venueIds: venueIds, includeChildren: children})

            if (!proceed) {
                return [];
            }

            return this.networkFlatGrid.getVenueNetworks({orgId: ven?.orgId, venueId: id, venuelist, search, offset, limit, order, orderBy, networkType, columns, filter, networkServiceType: networkType})

        } catch (e) {
            this.error(
                `Error: `, e
            );
            Util.throwInternalError(e);
        }
    }

    @get("/v2/network/venue/{venueId}/count", {
        responses: {
            '200': {
                description: "Count of networks for venue",
                content: {
                    "application/json": {
                        schema: {
                            type: "integer",
                        },
                    },
                },
            },
        },
        summary: "Get network count for a venue (V2)",
        description: `Returns the total count of networks attached to a venue, supporting the same filtering options as the list endpoint.

**Path Parameters:**
- \`venueId\`: Venue ID to count networks for

**Query Parameters:**
- \`venueIds\`: Comma-separated venue IDs to filter (overrides path parameter if provided)
- \`search\`: Search term for network name (case-insensitive)
- \`order\`: Sort order (not used for count, but accepted for API consistency)
- \`orderBy\`: Sort field (not used for count, but accepted for API consistency)
- \`children\`: Include child venues (default: false)
- \`networkType\`: Filter by network service type
- \`columns\`: Column filter (not used for count, but accepted for API consistency)

**Behavior:**
- Uses network flat grid service for counting
- Applies same filters as list endpoint
- Returns 0 if venue list resolution fails

**Response:**
- Returns integer count of matching networks
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient venue permissions
- \`404\`: Venue not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findNetworkByVenuev2count(
        @param(venueIdPathProperty) id: number,
        @param(venueIdFilter) venueIds: string,
        @param(searchNetworkProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByProperty) orderBy: string,
        @param(childrenQueryProperty) children: boolean,
        @param(networkTypeQueryProperty) networkType: string,
        @param(networkVenueColumnProperty) columns: string,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => venue id: ${id}`
            );
            search = search ? search.trim().toLowerCase() : search

            columns = columns ?? 'Type, Bands, Venue, Infrastructure,VenueNames,AppliedTo,WirelessAuth';
            columns = Util.toArray(columns ? columns?.trim() : '', false);

            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
            children = children ? children : false;


            const ven = await this.venueRepository.findOne({
                where: {venueId: id, isActive: true},
            });

            if (!ven) {
                this.error(
                    `Error: venue ${id} : ${ErrorMessage.VENUE_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    `${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                ven?.orgId ? ven.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({venueId: id, sessionId: ven?.orgId});
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var {venuelist, proceed} = this.getVenueList({venueId: id, children: ven?.children!, venueIds: venueIds, includeChildren: children})

            if (!proceed) {
                return {all: 0, wireless: 0, wired: 0};
            }

            return this.networkFlatGrid.getVenueNetworksCount({orgId: ven?.orgId, venueId: id, venuelist, search, order, orderBy, networkType, columns, networkServiceType: networkType})

        } catch (e) {
            this.error(
                `Error: `, e
            );
            Util.throwInternalError(e);
        }
    }

    @get("/v1/network/infrastructure/{id}", {
        responses: {
            '200': {
                description: "Array of Network model instances with infrastructure-specific metadata",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(networkProperty, [
                                        "venueId",
                                        "venueIdDelete",
                                        "configuration",
                                        "venueCount",
                                        "infrastructureCount",
                                    ]),
                                    appliedTo: {
                                        type: "array",
                                        items: {type: "string"},
                                        description: "Network types applied: 'wireless', 'wired', or both"
                                    },
                                    wirelessAuth: {
                                        type: "string",
                                        description: "Wireless authentication type"
                                    },
                                    wifiBands: {
                                        type: "array",
                                        items: {type: "string"},
                                        description: "Enabled WiFi bands for this infrastructure"
                                    },
                                    blockedBands: {
                                        type: "array",
                                        items: {type: "string"},
                                        description: "Bands blocked by RF profile"
                                    },
                                    radSecWarning: {
                                        type: "boolean",
                                        description: "True if network requires RadSec but AP profile doesn't enable it"
                                    },
                                    apProfileId: {type: "integer"},
                                    apProfileName: {type: "string"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "List networks for an infrastructure item",
        description: `Retrieves all networks attached to a specific access point infrastructure item. Returns network details enriched with infrastructure-specific metadata including band configurations, blocked radios, and RadSec warnings.

**Key Validations:**
- Infrastructure existence, active status, and AP category validation
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be an access point)

**Behavior:**
- Fetches RF profile, AP profile, venue networks, infrastructure networks, and port mappings in parallel
- Determines blocked radio bands from RF profile configuration
- Aggregates wireless and wired network attachments (venue-level, infra-level, and port mappings)
- Deduplicates networks by \`networkId\`
- Enriches each network with:
  - \`appliedTo\`: ['wireless'] | ['wired'] | ['wireless', 'wired']
  - \`wirelessAuth\`: Derived from \`networkTypeId\` or \`configuration.wireless.networkType\`
  - \`wifiBands\`: Bands from attached network record or default ["2G", "5G"]
  - \`blockedBands\`: Bands disabled in RF profile
  - \`radSecWarning\`: True if network requires RadSec but AP profile doesn't enable radius-proxy
  - \`apProfileId\` and \`apProfileName\`: AP profile details
- Sorts results by \`networkId\` ascending

**Response:**
- Returns array of enriched network objects
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not an access point
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
    async findNetworkByInfra(
        @param(infraItemIdPathProperty) id: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => infrastructure id: ${id}`
            );
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);
            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, infraTypeId: {inq: AP}},
            });
            this.debug(
                `Infrastructure details infra: ${JSON.stringify(
                    infra
                )} `
            );
            if (!infra) {
                this.error(
                    `Error: infrastrucutre ${id} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                    }`
                );

                Util.throwCustomError(
                    404,
                    `${id} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                infra?.orgId ? infra.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({venueId: infra?.venueId, sessionId: infra?.orgId});
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            const events: any = await Promise.all([
                this.profileRepository.findOne({where: {profileId: infra?.rfProfileId, isActive: true}}),
                this.attachedNetworkRepository.find({where: {venueId: infra?.venueId}}),
                this.infraNetworkRepository.find({where: {infraItemId: id}}),
                this.profileRepository.findOne({where: {profileId: infra?.apProfileId, isActive: true}}),
                this.wiredPortNetworkMappingRepository.find({where: {infraItemId: id}}),
                this.venueNetworkPortMappingRepository.find({where: {venueId: infra?.venueId, infraTypeId: infra?.infraTypeId}}),
            ])

            this.debug(
                `rfProfile: ${JSON.stringify(
                    events[0]
                )}`
            );

            var blockedRadios = [] as any;
            var attachedNetworksRaw = [...events[4], ...events[5], ...events[1], ...events[2]] as any;
            var attachedNetworks = [...new Map(attachedNetworksRaw.map((n: any) => [n.networkId, n])).values()] as any;
            var profileRadSec = events[3]?.profileConfiguration?.apProfile?.services?.["radius-proxy"]?.enable ? events[3]?.profileConfiguration?.apProfile?.services?.["radius-proxy"]?.enable : false;

            events[0]?.profileConfiguration?.rfProfile?.radios?.map((radio: any) => {
                if (!radio.enable) {
                    blockedRadios.push(radio.band);
                }
            })

            this.debug(
                `AttachedNetwork: ${JSON.stringify(
                    attachedNetworks
                )}`
            );

            const response = await Promise.all(
                attachedNetworks.map(async (network: {networkId: number, bands: string[]}) => {
                    const net = await this.readerNetworkRepository.findOne({
                        where: {networkId: network.networkId, isActive: true},
                    });

                    if (!net) return null;
                    const netConfig = net.configuration as {wireless: any, wired: any};
                    let _networks: any = [];
                    let isWireless = netConfig?.wireless && Object.keys(netConfig.wireless).length > 0;
                    const isWired = netConfig?.wired && Object.keys(netConfig.wired).length > 0;
                    if (isWireless && isWired) {
                        _networks = ['wireless', 'wired'];
                    } else if (isWireless) {
                        _networks = ['wireless'];
                    } else if (isWired) {
                        _networks = ['wired'];
                    } else if (net.networkTypeId) {
                        _networks = ['wireless'];
                        isWireless = true;
                    }
                    let _wirelessAuth = null;
                    if (net.networkTypeId) {
                        switch (net.networkTypeId) {
                            case 1: _wirelessAuth = 'PASSPHRASE'; break;
                            case 2: _wirelessAuth = 'PUBLIC'; break;
                            case 3: _wirelessAuth = 'MPSK_AAA'; break;
                            case 4: _wirelessAuth = 'ENTERPRISE_AAA'; break;
                            case 5: _wirelessAuth = 'MPSK_SERVICE'; break;
                            case 6: _wirelessAuth = 'PASSPOINT'; break;
                        }
                    } else if (isWireless) {
                        _wirelessAuth = netConfig.wireless?.networkType;
                    }

                    const config = net.configuration as {radSec?: boolean; wifiBands?: any};
                    const networkRadSec = config?.radSec ?? false;

                    return {
                        ...net,
                        appliedTo: _networks,
                        wirelessAuth: _wirelessAuth,
                        wifiBands: isWireless ? (config?.wifiBands || (network?.bands?.length ? network.bands : ["2G", "5G"])) : null,
                        blockedBands: isWireless ? blockedRadios : [],
                        radSecWarning: networkRadSec && !profileRadSec,
                        apProfileId: events[3]?.profileId,
                        apProfileName: events[3]?.profileName
                    };
                })
            ).then(results => results.filter(Boolean));

            this.debug(
                `Response[]: ${JSON.stringify(
                    response
                )}`
            );

            const data = response.sort((a: any, b: any) => a.networkId - b.networkId);
            this.info(
                `Returning network in venue ${id}: ${JSON.stringify(
                    data
                )}`
            );
            return data;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @post("/v1/network/{id}/venue/{venueId}", {
        responses: {
            '200': {
                description: "Network attached to Venue",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                ...Util._objectWithoutProperties(networkProperty, [
                                    "venueId",
                                    "venueIdDelete",
                                    "venueCount",
                                ]),
                                infraCount: {type: "integer"},
                                infraNetworkCount: {type: "integer"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Attach a network to a venue",
        description: `Attaches an existing network to a venue. Validates venue capacity and organization matching before creating the attachment.

**Key Validations:**
- Venue existence and active status
- Network existence and active status
- Organization matching between venue and network
- Organization validity and venue-level permissions
- SSID limit per venue (max ${NUMBER_OF_SSID})
- Prevents duplicate attachments

**Path Parameters:**
- \`id\`: Network ID to attach
- \`venueId\`: Venue ID to attach network to

**Behavior:**
- Unassigns any conflicting same-name networks from the venue before attaching
- Triggers asynchronous config push to all infrastructure in the venue
- Returns network object enriched with infrastructure counts

**Response:**
- Returns network object with:
  - \`infraCount\`: Number of infrastructure items in venue
  - \`infraNetworkCount\`: Number of infrastructure items already attached to this network
- HTTP Status 201 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue or network not found
- \`405\`: Maximum SSID limit exceeded for venue
- \`409\`: Venue already attached to network
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async attachNetworkToVenue(
        @param(venueIdPathProperty) venueId: number,
        @param(networkIdPathProperty) id: number
    ): Promise<any> {

        var identId = this.currentUser?.identityId;
        try {

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            var validData = await Promise.all([
                this.venueRepository.findOne({
                    where: {venueId: venueId, isActive: true},
                }),
                this.networkRepository.findOne({
                    where: {networkId: id, isActive: true},
                }),
                this.infrastructureRepository.find({
                    where: {venueId: venueId, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}
                }),
                this.infraNetworkRepository.find({
                    where: {networId: id}
                })
            ]);

            if (!validData[0]) {
                this.error(`VenueId : ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            if (!validData[1]) {
                this.error(`Networ Id ${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    `${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            if (validData[0]?.orgId != validData[1]?.orgId) {
                this.error(
                    `${validData[0]?.venueName} venue and ${validData[1]?.networkName} network doesn't have the same organization`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                validData[0]?.orgId ? validData[0].orgId : -1, true
            );
            this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: validData[0]?.orgId});

            if (!validateOrg) {
                this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            let attachedNetwork = await this.attachedNetworkRepository.find({
                where: {venueId: venueId},
                fields: {id: false},
            });

            if (
                Array.isArray(attachedNetwork) &&
                attachedNetwork.length &&
                attachedNetwork.filter((item: any) => item.networkId == id).length
            ) {
                this.error(`Venue ${venueId} already attached to network`);

                Util.throwCustomError(
                    409,
                    ErrorMessage.VENUE_ATTACH_NETWORK,
                    ErrorCode.VENUE_ATTACH_NETWORK
                );
            }

            await this.networkUtil.unassignSameNetwork([venueId], validData[1]?.orgId, validData[1]?.networkName, id, [], identId, this.toString());

            if (attachedNetwork.length + 1 > NUMBER_OF_SSID) {
                this.response.status(405);
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NUMBER_OF_SSID + validData[0]?.venueName,
                    ErrorCode.MAXIMUM_NUMBER_OF_SSID
                );
            }

            this.infraProcessUtil.createNetworkProcess([], [venueId], id, identId, this.toString());

            var finalResponse: any = validData[1];
            finalResponse.infraCount = validData[2]?.length ? validData[2].length : 0;
            finalResponse.infraNetworkCount = validData[3]?.length ? validData[3].length : 0;
            this.response.status(201);
            return Util._objectWithoutProperties(finalResponse, [
                "updatedAt",
                "createdAt",
                "isActive",
            ]);
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @put("/v1/network/venue/{venueId}", {
        responses: {
            '204': {
                description: "Assign or Remove Networks from Venue",
            },
        },
        summary: "Bulk assign or remove networks for a venue",
        description: `Replaces all network attachments for a venue with the provided list. Detaches existing networks not in the list and attaches new networks from the list.

**Key Validations:**
- Venue existence and active status
- Network existence and active status for all provided networks
- Organization matching for all networks
- Organization validity and venue-level permissions
- SSID limit per venue (max ${NUMBER_OF_SSID})

**Path Parameters:**
- \`venueId\`: Venue ID to update network attachments for

**Required Fields:**
- \`networks\`: Array of network IDs to attach to the venue
- \`orgId\`: Organization ID

**Behavior:**
- Validates all provided network IDs exist and belong to the same organization
- Determines networks to add (not currently attached) and remove (currently attached but not in list)
- Calls \`createNetworkProcess\` for new attachments
- Calls \`deleteNetworkFromVenue\` and \`deleteNetworkProcess\` for detachments
- Unassigns conflicting same-name networks before attaching new ones
- Operations performed atomically

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue or one or more networks not found
- \`405\`: Maximum SSID limit exceeded
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async assignRemoveNetworks(
        @param(venueIdPathProperty) venueId: number,
        @requestBody({
            description: "Assign or Remove Networks from Venue",
            content: {
                "application/json": {
                    schema: {
                        title: "UpdateVenueNetworks",
                        description: "UpdateVenueNetworks",
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "networks", "orgId"
                        ],
                        properties: {
                            networks: {type: "array", items: {type: "number"}},
                            orgId: {type: "number"}
                        } as SchemaObject,
                    },
                },
            },
        })
        network: any
    ): Promise<any> {

        var identId = this.currentUser?.identityId;
        try {

            this.info(
                `Params => venueId: ${venueId} networks: ${JSON.stringify(network)}`
            );

            const venueData = await this.venueRepository.findOne({where: {venueId: venueId, isActive: true, orgId: network.orgId}});

            if (!venueData) {
                this.error(`Venue Id ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            var validAddNetworks = [] as any;
            var invalidNetworks = [] as any;

            await Promise.all(network.networks.map(async (netId: any) => {
                var networkData = await this.networkRepository.findOne({where: {networkId: netId, orgId: network.orgId, isActive: true}});

                if (networkData) {
                    validAddNetworks.push(netId);
                } else {
                    invalidNetworks.push(netId);
                }

            }))

            if (invalidNetworks.length > 0) {
                this.error(`Networks: ${ErrorMessage.NETWORK_NOT_FOUND} Ids: ${JSON.stringify(invalidNetworks)}`);

                Util.throwCustomError(
                    404,
                    `${JSON.stringify(invalidNetworks)} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            if (validAddNetworks.length > NUMBER_OF_SSID) {
                this.response.status(405);
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NUMBER_OF_SSID + venueData?.venueName,
                    ErrorCode.MAXIMUM_NUMBER_OF_SSID
                );
            }


            const validateOrg = await this.orgUtil.verifyParent(
                network.orgId, true
            );

            this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: network.orgId});

            if (!validateOrg) {
                this.error(`Validate Org : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var alreadyPresentNetworks = await this.attachedNetworkRepository.find({where: {venueId: venueId}});
            alreadyPresentNetworks = alreadyPresentNetworks.map((net: any) => net.networkId);

            var networksToBeRemoved = alreadyPresentNetworks.filter((network: any) => !validAddNetworks.includes(network));

            this.info(`Networks delete on venueId : ${venueId} are ${JSON.stringify(networksToBeRemoved)}`)

            var networksToBeCreated = validAddNetworks.filter((network: any) => !alreadyPresentNetworks.includes(network));

            this.info(`Networks create on venueId : ${venueId} are ${JSON.stringify(networksToBeCreated)}`)

            if (networksToBeRemoved.length > 0) {
                const safeNetworksToRemove = Util.sanitizeNumericArray(networksToBeRemoved);
                const removePlaceholders = safeNetworksToRemove.map((_: any, i: number) => `$${i + 2}`).join(',');
                var removeNetworks = await this.attachedNetworkRepository.execute(`DELETE FROM public."AttachedNetwork" WHERE venueid = $1 and networkid in (${removePlaceholders})`, [venueId, ...safeNetworksToRemove]);
                this.info(`Networks delete on venueId : ${venueId} are ${JSON.stringify(safeNetworksToRemove)}`)
            }

            if (networksToBeCreated.length > 0) {
                const safeNetworksToCreate = Util.sanitizeNumericArray(networksToBeCreated);
                const createParams: any[] = [];
                const createPlaceholders = safeNetworksToCreate.map((id: any, i: number) => {
                    const offset = i * 2;
                    createParams.push(id, venueId);
                    return `($${offset + 1},$${offset + 2})`;
                }).join(',');
                let createQuery = `insert into public."AttachedNetwork"(networkid,venueid)
        values ${createPlaceholders};`

                var createNetworks = await this.attachedNetworkRepository.execute(createQuery, createParams);

                this.info(`networks create response with venueId : ${venueId} is ${JSON.stringify(createNetworks)}`)

                this.info(`networks created with venueId : ${venueId} are ${JSON.stringify(networksToBeCreated)}`)
            }

            this.info(`Remaning networks attached with venueId : ${venueId} are ${JSON.stringify(validAddNetworks)}`)

            this.infraProcessUtil.updateNetworkProcess([], [venueId], identId, this.toString());

            return;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @del("/v1/network/{id}/venue/{venueId}", {
        responses: {
            '204': {
                description: "Delete Network from Venue",
            },
        },
        summary: "Detach a network from a venue",
        description: `Removes a network attachment from a venue. Triggers configuration updates on all affected infrastructure items in the venue.

**Key Validations:**
- Venue existence and active status
- Network existence and active status
- Organization matching between venue and network
- Organization validity and venue-level permissions
- Network must be currently attached to the venue

**Path Parameters:**
- \`id\`: Network ID to detach
- \`venueId\`: Venue ID to detach network from

**Behavior:**
- Validates network is currently attached to venue
- Calls \`deleteNetworkFromVenue\` utility to remove database association
- Triggers \`deleteNetworkProcess\` to push config updates to all infrastructure in venue
- Emits venue event for the affected venue

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Network not attached to venue
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue or network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
    async removeNetworkToVenue(
        @param(venueIdPathProperty) venueId: number,
        @param(networkIdPathProperty) id: number
    ): Promise<any> {

        var identId = this.currentUser?.identityId;
        try {

            const validData = await Promise.all([
                this.venueRepository.findOne({
                    where: {venueId: venueId, isActive: true},
                }),
                this.networkRepository.findOne({
                    where: {networkId: id, isActive: true},
                }),
            ]);

            if (!validData[0]) {
                this.error(`Venue Id ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            if (!validData[1]) {
                this.error(`Network Id ${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    `${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            if (validData[0]?.orgId != validData[1]?.orgId) {
                this.error(
                    `${validData[0]?.venueName} venue and ${validData[1]?.networkName} network doesn't have the same organization`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                validData[0]?.orgId ? validData[0].orgId : -1, true
            );

            this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: validData[0]?.orgId});

            if (!validateOrg) {
                this.error(`Validate Org : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            var attachedNetwork = await this.networkRepository.execute(
                `select array_agg(networkid) as attachednetwork
				FROM public."AttachedNetwork" WHERE venueid = $1`,
                [venueId]
            )

            attachedNetwork = attachedNetwork[0].attachednetwork;
            if (
                !attachedNetwork ||
                (Array.isArray(attachedNetwork) && !attachedNetwork.includes(id))
            ) {
                this.error(`Venue ${venueId} already removed from network`);
                this.response.status(409);
                Util.throwCustomError(
                    409,
                    ErrorMessage.VENUE_REMOVE_NETWORK,
                    ErrorCode.VENUE_REMOVE_NETWORK
                );
            }

            this.infraProcessUtil.deleteNetworkProcess([], [venueId], id, identId, this.toString());

            return;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    async updateNetworkProcess(id: any, network: any, oldConfig: any, identId: any) {
        try {
            var allowVen = await this.getVerifiedVenues(network.orgId, this.currentUser.permissionId, this.currentUser.allVenues);

            var remVenAttach = network.venueId.filter((ven: any) => !allowVen.includes(ven));

            var remVenDetach = network.venueIdDelete.filter((ven: any) => !allowVen.includes(ven));

            if (network.networkTypeId == 3 || network.networkTypeId == 4) {
                network.configuration.roamingOKC = oldConfig?.roamingOKC ? oldConfig.roamingOKC : this.networkUtil.generateRoamingOKC(identId, this.toString());
            }

            if (remVenAttach.length > 0 || remVenDetach.length > 0) {

                Util.throwCustomError(
                    403,
                    ErrorMessage.NETWORK_PERMISSION,
                    ErrorCode.NETWORK_PERMISSION
                );
            }

            if ((!network.configuration?.domainIdentifier) || network.configuration?.domainIdentifier == "") {
                if ((!oldConfig?.domainIdentifier) || oldConfig?.domainIdentifier == "") {
                    network.configuration.domainIdentifier = this.createUniqueDomainIdentifier(this.toString());
                } else {
                    network.configuration.domainIdentifier = oldConfig.domainIdentifier;
                }
            }

            let requestConfiguration = JSON.parse(JSON.stringify(network.configuration));
            let dbConfiguration = JSON.parse(JSON.stringify(oldConfig));

            delete requestConfiguration.description;
            delete dbConfiguration.description;

            if (isEqual(dbConfiguration, requestConfiguration)) {

                if (network.venueId.length > 0) {
                    let alreadyAttachedVenues: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
                    alreadyAttachedVenues = alreadyAttachedVenues.map((venue: any) => venue.venueId);

                    network.venueId = network.venueId.filter((id: any) => !alreadyAttachedVenues.includes(id));

                }

                if (network.infrastructures.length > 0) {
                    let alreadyAttachedInfras: any = await this.infraNetworkRepository.find({where: {networkId: id}});
                    alreadyAttachedInfras = alreadyAttachedInfras.map((infra: any) => infra.infraItemId);

                    network.infrastructures = network.infrastructures.filter((id: any) => !alreadyAttachedInfras.includes(id));

                }

            }

            if (!this.currentUser.isShastaAdmin) {

                delete dbConfiguration.ieee80211k["neighbor-reports"].enable
                delete requestConfiguration.ieee80211k["neighbor-reports"].enable
                if (!isEqual(dbConfiguration.ieee80211k, requestConfiguration.ieee80211k)) {

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INSUFFICIENT_SCOPE,
                        ErrorCode.INSUFFICIENT_SCOPE
                    );
                }

            }

            var notValidVenues: string[] = [];
            var notValidInfrastructures: string[] = [];
            var createVenue: number[] = [];
            var createInfra: number[] = [];
            var updateInfra: number[] = [];
            var updateVenue: number[] = [];
            var permissionVenue: string[] = [];
            var permissionInfra: string[] = [];

            let result: any = await Promise.all([
                this.updateVenuewithNetwork(
                    network.venueId,
                    network.orgId,
                    id,
                    network.networkName
                ),
                this.updateInfrawithNetwork(
                    network.infrastructures,
                    network.orgId,
                    id,
                    network.networkName
                ),
                this.validateDeleteVenue(network.venueIdDelete, id, identId)
            ]);


            network.venueIdDelete = result[2];

            if (result[0]) {

                if (result[0].venues && result[0].venues.length) {
                    result[0].venues.map((item: any) => {

                        try {

                            if (!network.venueIdDelete.includes(item.venue_id)) {
                                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
                                let netCount = item.net ? item.net : 0;

                                if (item.updateNet != undefined) {
                                    updateVenue.push(item.venue_id);
                                }

                                if (netCount + 1 > NUMBER_OF_SSID) {
                                    notValidVenues.push(item.name);
                                }

                                if (netCount + 1 <= NUMBER_OF_SSID && !item.updateNet) {
                                    createVenue.push(item.venue_id);
                                }
                            }


                        } catch (error) {
                            permissionVenue.push(item.name);
                            this.error(`invalid operation performed on ${item.venue_id}:${JSON.stringify(error)}`)
                        }

                    })
                }

                if (result[0].infrastructures && result[0].infrastructures.length) {
                    result[0].infrastructures.map((item: any) => {
                        try {

                            if (!network.venueIdDelete.includes(item.venueId)) {

                                this.orgUtil.verifyVenueLevel({venueId: item.venueId, sessionId: network.orgId})
                                let netCount = item.net ? item.net : 0;

                                if (netCount + 1 > NUMBER_OF_SSID && !updateVenue.includes(item.venueId)) {
                                    notValidInfrastructures.push(item.infraDisplayName);
                                }
                                network.infrastructureIdDelete.push(item.infraItemId);
                            }
                        } catch (error) {
                            permissionInfra.push(item.infraDisplayName);
                            this.error(`invalid operation performed on ${item.infraItemId}:${JSON.stringify(error)}`)
                        }

                    })
                }
            }

            if (result[1]) {

                if (result[1] && result[1].length) {
                    result[1].map((item: any) => {
                        try {

                            if (!(createVenue.includes(item.venue_id) || updateVenue.includes(item.venue_id) || network.infrastructureIdDelete.includes(item.infra_item_id))) {
                                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})

                                let netCount = item.net ? item.net : 0;

                                if (network.venueIdDelete.includes(item.venue_id)) {
                                    netCount = netCount - 1;
                                }

                                if (netCount + 1 > NUMBER_OF_SSID) {
                                    notValidInfrastructures.push(item.infra_display_name);
                                }

                                if (item.updateNet != undefined) {
                                    updateInfra.push(item.infra_item_id);
                                }

                                if (netCount + 1 <= NUMBER_OF_SSID && !item.updateNet) {
                                    createInfra.push(item.infra_item_id);
                                }

                            }

                        } catch (error) {
                            permissionInfra.push(item.infra_display_name);
                            this.error(`invalid operation performed on ${item.infra_item_id}:${JSON.stringify(error)}`)
                        }

                    })
                }

            }

            network.infrastructureIdDelete = await this.validateDeleteInfra(network.infrastructureIdDelete, id, identId);

            this.debug(
                `createVenue: ${JSON.stringify(
                    createVenue
                )}`
            );
            this.debug(
                `updateVenue: ${JSON.stringify(
                    updateVenue
                )}`
            );

            this.debug(
                `createInfra: ${JSON.stringify(
                    createInfra
                )}`
            );
            this.debug(
                `updateInfra: ${JSON.stringify(
                    updateInfra
                )}`
            );

            this.debug(
                `notValidVenues: ${JSON.stringify(
                    notValidVenues
                )}`
            );

            this.debug(
                `notValidInfrastructures: ${JSON.stringify(
                    notValidInfrastructures
                )}`
            );


            this.debug(
                `venueIdDelete: ${JSON.stringify(
                    network.venueIdDelete
                )}`
            );

            this.debug(
                `infrastructureIdDelete: ${JSON.stringify(
                    network.infrastructureIdDelete
                )}`
            );

            if (notValidVenues.length > 0) {
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NUMBER_OF_SSID + (notValidVenues),
                    ErrorCode.MAXIMUM_NUMBER_OF_SSID
                );
            }

            if (notValidInfrastructures.length > 0) {
                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (notValidInfrastructures),
                    ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
                );
            }


            let networkObj = {
                networkName: network.networkName,
                configuration: network.configuration,
                networkTypeId: network.networkTypeId,
                orgId: network.orgId,
                description: network.configuration.description,
                updatedAt: new Date(),
            };

            const net = await this.networkRepository.updateById(
                id,
                networkObj as any
            );
            this.debug(
                `NetworkRepo updateById() net: ${JSON.stringify(
                    net
                )}`
            );

            await this.networkUtil.unassignSameNetwork(createVenue, network.orgId, network.networkName, id, createInfra, identId, this.toString());


            this.infraProcessUtil.createNetworkProcess(createInfra, createVenue, id, identId, this.toString());
            this.infraProcessUtil.updateNetworkProcess(updateInfra, updateVenue, identId, this.toString());
            this.infraProcessUtil.deleteNetworkProcess(network.infrastructureIdDelete, network.venueIdDelete, id, identId, this.toString());


            var venueEvent = [...createVenue, ...updateVenue, ...network.venueIdDelete]

            if (venueEvent.length > 0) {
                const orgVenueEvent: orgVenueStructure[] = [{
                    orgId: network.orgId,
                    venues: venueEvent
                }]
                this.cloudEventUtil.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
            }


            this.response.status(200);
            var updatedNetworkData = await this.networkRepository.findOne({
                where: {networkId: id, isActive: true},
            });
            this.debug(
                `NetworkRepo updatedNetworkData: ${JSON.stringify(
                    updatedNetworkData
                )}`
            );
            let res = JSON.parse(JSON.stringify(updatedNetworkData));

            res.permissionVenue = permissionVenue;
            res.permissionInfra = permissionInfra;
            this.debug(
                `Res: ${JSON.stringify(
                    res
                )}`
            );
            const data = Util._objectWithoutProperties(res, [
                "updatedAt",
                "createdAt",
                "isActive",
            ]);
            this.info(
                `Returning data: ${JSON.stringify(
                    data
                )}`
            );
            return data;
        } catch (err) {
            this.error(
                `updateNetworkProcess Error: ${Util.stringifyError(err)}`
            );
            Util.throwInternalError(err);
        }
    }

    async getVerifiedVenues(orgId: number, permissionId: number, allVenues: any) {
        try {
            var venueList = [] as any;
            var venueQuery = `select array_agg(distinct venue_id) as venues from "Venue" where is_active = true and org_id = $1`

            if (permissionId == orgId) {
                if (allVenues) {
                    let venuesQuery: any = await this.venueRepository.execute(venueQuery, [orgId])
                    venueList = venuesQuery[0]?.venues;
                } else {
                    venueList = this.orgUtil.allowedVenues(orgId);
                }
            } else {
                let venuesQuery: any = await this.venueRepository.execute(venueQuery, [orgId])
                venueList = venuesQuery[0]?.venues;
                return venueList;
            }

            if (venueList?.length > 0) {
                const {results, errors} = await PromisePool.withConcurrency(Math.min(10, venueList?.length))
                    .for(venueList)
                    .process(async (venueid: any) => {
                        try {
                            this.orgUtil.verifyVenueLevel({venueId: venueid, sessionId: orgId});
                        } catch {
                            this.error(`getVerifiedVenues: orgId: ${orgId} Venue ${venueid} doesnot have infra permission`);
                            var index = venueList.indexOf(venueid);
                            if (index !== -1) {
                                venueList.splice(index, 1);
                            }
                        }
                    })
            }

            return venueList;

        } catch (error) {
            this.error(`getVerifiedVenues: orgId: ${orgId} Error: ${Util.stringifyError(error)}`);
        }
    }

    async combineVenuewithNetwork(venues: any, orgId: number, networkName: string) {
        try {
            if (
                !venues ||
                (venues && Array.isArray(venues) && !venues.length) ||
                !orgId
            ) {
                return null;
            }

            venues = Array.from(new Set(venues));
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const result = await Promise.all([
                (() => {
                    const _vPh = venues.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.venueRepository.execute(
                        Util.buildArrayQuery(
                            "Venue",
                            `venue_id IN(${_vPh}) and org_id = $${venues.length + 1} and is_active = true`,
                            ["venue_id", "name"]
                        ),
                        [...venues, orgId]
                    );
                })(),
                this.attachedNetworkRepository.execute(
                    `select venueid as venue_id, count(venueid)::integer from public."Network" network
                inner join (select networkid,venueid from public."AttachedNetwork" where venueid in (${venues.map((_: any, i: number) => `$${i + 3}`).join(',')})) net
                on network.network_id = net.networkid where network.network_name != $1
                and network.is_active = true and network.org_id = $2 group by venue_id`,
                    [networkName, orgId, ...venues]
                ),
                this.infrastructureRepository.find({
                    where: {
                        venueId: {inq: venues},
                        isActive: true,
                        orgId: orgId,
                        infraTypeId: {inq: AP}
                    }
                })
            ]);
            let venueList = result[0];
            let attachedNetworkList = result[1];
            let infraList = result[2];

            let attachedInfraNetworkList = [] as any;

            if (infraList.length) {
                const _infraIds = infraList.map((value: any) => value.infraItemId);
                const _ph = _infraIds.map((_: any, i: number) => `$${i + 1}`).join(',');
                attachedInfraNetworkList = await this.infrastructureRepository.execute(
                    Util.buildArrayQuery(
                        "InfraNetwork",
                        `infra_item_id IN(${_ph}) group by infra_item_id`,
                        ["infra_item_id", "count(infra_item_id)::integer"]
                    ),
                    _infraIds
                )
            }


            let venueNetListSet = attachedNetworkList.reduce(
                (acc: any, item: any) => {
                    acc.set(item.venue_id, item.count);
                    return acc;
                },
                new Map()
            );
            let venueListSet = venueList.reduce((acc: any, item: any) => {
                if (venueNetListSet.has(item.venue_id)) {
                    item.net = venueNetListSet.get(item.venue_id);
                } else {
                    item.net = 0;
                }
                acc.set(item.venue_id, item);
                return acc;
            }, new Map());

            let infraNetListSet = attachedInfraNetworkList.reduce((acc: any, item: any) => {
                acc.set(item.infra_item_id, item.count);
                return acc;
            }, new Map())

            let infraListSet = infraList.reduce((acc: any, item: any) => {

                let venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;

                if (infraNetListSet.has(item.infraItemId)) {
                    item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
                } else {
                    item.net = venueCount;
                }
                acc.set(item.infraItemId, item);
                return acc;

            }, new Map());

            if (venues.length != venueList.length) {
                const notFoundVenue = venues.reduce((acc: any, item: any) => {
                    if (venueListSet.has(item) == false) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundVenue.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            } else {
                return {
                    venues: Array.from(venueListSet.values()),
                    infrastructures: Array.from(infraListSet.values())
                };
            }
        } catch (e) {
            throw e;
            return null;
        }
    }

    async combineInfrawithNetwork(infrastructures: any, orgId: number, networkName: string) {
        try {
            if (
                !infrastructures ||
                (infrastructures && Array.isArray(infrastructures) && !infrastructures.length) ||
                !orgId
            ) {
                return null;
            }
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);
            infrastructures = Array.from(new Set(infrastructures));

            const result = await Promise.all([
                (() => {
                    const _iPh = infrastructures.map((_: any, i: number) => `$${i + 1}`).join(',');
                    const _apPh = AP.map((_: any, i: number) => `$${i + infrastructures.length + 2}`).join(',');
                    return this.infrastructureRepository.execute(
                        Util.buildArrayQuery(
                            "Infrastructure",
                            `infra_item_id IN(${_iPh}) and org_id = $${infrastructures.length + 1} and is_active = true and infra_type_id in (${_apPh})`,
                            ["infra_item_id", "infra_display_name", "venue_id"]
                        ),
                        [...infrastructures, orgId, ...AP]
                    );
                })(),
                this.infrastructureRepository.execute(
                    `select infra_item_id, count(infra_item_id)::integer from public."Network" network inner join
                (select network_id,infra_item_id from public."InfraNetwork" where infra_item_id in (${infrastructures.map((_: any, i: number) => `$${i + 3}`).join(',')})) net
                on network.network_id = net.network_id where network.network_name != $1 and
                network.is_active = true and network.org_id = $2 group by infra_item_id`,
                    [networkName, orgId, ...infrastructures]
                ),
            ]);
            let infraList = result[0];
            let attachedNetworkList = result[1];

            let venueList = result[0].map((infra: any) => infra.venue_id);

            let venueAttachedNetworkList = [] as any;
            if (venueList.length > 0) {
                const _vPh = venueList.map((_: any, i: number) => `$${i + 1}`).join(',');
                venueAttachedNetworkList = await this.venueRepository.execute(
                    Util.buildArrayQuery(
                        "AttachedNetwork",
                        `venueid IN(${_vPh}) group by venue_id`,
                        ["venueid as venue_id", "count(venueid)::integer"]
                    ),
                    venueList
                )
            }

            let infraNetListSet = attachedNetworkList.reduce(
                (acc: any, item: any) => {
                    acc.set(item.infra_item_id, item.count);
                    return acc;
                },
                new Map()
            );

            let venueNetListSet = venueAttachedNetworkList.reduce(
                (acc: any, item: any) => {
                    acc.set(item.venue_id, item.count);
                    return acc;
                },
                new Map()
            );

            let infraListSet = infraList.reduce((acc: any, item: any) => {

                let venueCount = venueNetListSet.get(item.venue_id) ? venueNetListSet.get(item.venue_id) : 0;

                if (infraNetListSet.has(item.infra_item_id)) {
                    item.net = infraNetListSet.get(item.infra_item_id) + venueCount;
                } else {
                    item.net = venueCount;
                }
                acc.set(item.infra_item_id, item);
                return acc;
            }, new Map());

            if (infrastructures.length != infraList.length) {
                const notFoundInfra = infrastructures.reduce((acc: any, item: any) => {
                    if (infraListSet.has(item) == false) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            } else {
                return Array.from(infraListSet.values());
            }
        } catch (e) {
            throw e;
            return null;
        }
    }

    async combineWiredInfrawithNetwork(wiredInfrastructure: any[], orgId: number, networkServiceType: string, builtIn: boolean = false) {
        try {
            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length) ||
                !orgId
            ) {
                return null;
            }

            // Extract unique infrastructure IDs
            const infraItemIds = Array.from(new Set(wiredInfrastructure.map((item: any) => item.infraItemId)));

            // Query infrastructures
            const _infraPh = infraItemIds.map((_: any, i: number) => `$${i + 1}`).join(',');
            const infraList = await this.infrastructureRepository.execute(
                Util.buildArrayQuery(
                    "Infrastructure",
                    `infra_item_id IN(${_infraPh}) and org_id = $${infraItemIds.length + 1} and is_active = true`,
                    ["infra_item_id", "infra_display_name", "venue_id", "infra_type_id"]
                ),
                [...infraItemIds, orgId]
            );

            if (infraItemIds?.length !== infraList?.length) {
                const notFoundInfra = infraItemIds.reduce((acc: any, item: any) => {
                    if (!infraList.find((infra: any) => infra.infra_item_id === item)) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            // Validate ports exist for each infrastructure
            const portValidationPromises = wiredInfrastructure.map(async (item: any) => {
                const existingPorts = await this.wiredPortsRepository.execute(
                    Util.buildArrayQuery(
                        "WiredPorts",
                        `infra_item_id = $1`,
                        ["port_id"]
                    ),
                    [item.infraItemId]
                );
                const existingPortIds = existingPorts.map((p: any) => p.port_id);
                const invalidPorts = item.portIds.filter((portId: number) => !existingPortIds.includes(portId));

                if (invalidPorts.length > 0) {
                    const infraInfo = infraList.find((i: any) => i.infra_item_id === item.infraItemId);
                    return {
                        infraItemId: item.infraItemId,
                        infraDisplayName: infraInfo?.infra_display_name || item.infraItemId,
                        invalidPorts
                    };
                }
                return null;
            });

            const portValidationResults = await Promise.all(portValidationPromises);
            const invalidPortsData = portValidationResults.filter(Boolean);

            if (invalidPortsData.length > 0) {
                const errorDetails = invalidPortsData.map((data: any) =>
                    `Switch '${data.infraDisplayName}' ports [${data.invalidPorts.join(', ')}]`
                ).join('; ');
                Util.throwCustomError(
                    404,
                    `${ErrorMessage.WIRED_PORT_NOT_FOUND}: ${errorDetails}`,
                    ErrorCode.WIRED_PORT_NOT_FOUND
                );
            }

            // Check for port conflicts with other ACCESS networks (only if current network is ACCESS type)
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            let conflictingPorts: any[] = [];

            if (isAccessNetwork) {
                // Get all port mappings for these infrastructures
                const allPortMappings = await this.infrastructureRepository.execute(
                    `SELECT wpnm.infra_item_id, wpnm.port_id, wpnm.network_id, n.network_name, n.network_service_type, n.built_in
                       FROM public."WiredPortNetworkMapping" wpnm
                       INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
                       WHERE wpnm.infra_item_id IN (${infraItemIds.map((_: any, i: number) => `$${i + 1}`).join(',')})
                         AND n.is_active = true
                         AND n.org_id = $${infraItemIds.length + 1}`,
                    [...infraItemIds, orgId]
                );

                // Determine AP infra type IDs to distinguish AP vs switch
                const apInfraTypeIds = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

                // Check for conflicts:
                // AP ports: no built_in exclusion — only one access network per port.
                // Switch ports + requesting network is built-in: no built_in exclusion.
                // Switch ports + requesting network is non-built-in: exclude built-in mappings (existing behaviour).
                wiredInfrastructure.forEach((item: any) => {
                    const infraInfo = infraList.find((i: any) => i.infra_item_id === item.infraItemId);
                    const isAP = apInfraTypeIds.includes(infraInfo?.infra_type_id);
                    const skipBuiltInFilter = isAP || builtIn;

                    item.portIds.forEach((portId: number) => {
                        const existingMapping = allPortMappings.find(
                            (mapping: any) =>
                                mapping.infra_item_id === item.infraItemId &&
                                mapping.port_id === portId &&
                                ACCESS_NETWORK_SERVICE_TYPES.includes(mapping.network_service_type) &&
                                (skipBuiltInFilter || !mapping.built_in)
                        );

                        if (existingMapping) {
                            conflictingPorts.push({
                                infraItemId: item.infraItemId,
                                infraDisplayName: infraInfo?.infra_display_name || item.infraItemId,
                                portId: portId,
                                existingNetworkId: existingMapping.network_id,
                                existingNetworkName: existingMapping.network_name
                            });
                        }
                    });
                });

                if (conflictingPorts.length > 0) {
                    const errorDetails = conflictingPorts.map((conflict: any) =>
                        `Infra '${conflict.infraDisplayName}' port ${conflict.portId} (assigned to '${conflict.existingNetworkName}')`
                    ).join('; ');
                    Util.throwCustomError(
                        409,
                        `${ErrorMessage.PORT_ALREADY_ASSIGNED}: ${errorDetails}`,
                        ErrorCode.PORT_ALREADY_ASSIGNED
                    );
                }
            }

            // Check venue-level permissions
            const venueIds = infraList.map((infra: any) => infra.venue_id);
            const allowedVenues = await this.getVerifiedVenues(orgId, this.currentUser.permissionId, this.currentUser.allVenues);

            const permissionInfra: string[] = [];
            const validInfrastructures: any[] = [];

            infraList.forEach((infra: any) => {
                if (!allowedVenues.includes(infra.venue_id)) {
                    permissionInfra.push(infra.infra_display_name);
                } else {
                    const wiredItem = wiredInfrastructure.find((w: any) => w.infraItemId === infra.infra_item_id);
                    validInfrastructures.push({
                        infraItemId: infra.infra_item_id,
                        infraDisplayName: infra.infra_display_name,
                        venueId: infra.venue_id,
                        portIds: wiredItem?.portIds || []
                    });
                }
            });

            return {
                validInfrastructures,
                permissionInfra,
                conflictingPorts
            };
        } catch (e) {
            throw e;
            return null;
        }
    }

    async updateInfrawithNetwork(infrastructures: any, orgId: number, networkId: number, networkName: string) {
        try {
            if (
                !infrastructures ||
                (infrastructures && Array.isArray(infrastructures) && !infrastructures.length) ||
                !orgId
            ) {
                return null;
            }

            infrastructures = Array.from(new Set(infrastructures));
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const result = await Promise.all([
                (() => {
                    const _iPh = infrastructures.map((_: any, i: number) => `$${i + 1}`).join(',');
                    const _apPh = AP.map((_: any, i: number) => `$${i + infrastructures.length + 2}`).join(',');
                    return this.infrastructureRepository.execute(
                        Util.buildArrayQuery(
                            "Infrastructure",
                            `infra_item_id IN(${_iPh}) and org_id = $${infrastructures.length + 1} and is_active = true and infra_type_id in (${_apPh})`,
                            ["infra_item_id", "infra_display_name", "venue_id"]
                        ),
                        [...infrastructures, orgId, ...AP]
                    );
                })(),
                (() => {
                    const _iPh2 = infrastructures.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.infrastructureRepository.execute(
                        Util.buildArrayQuery(
                            "InfraNetwork",
                            `infra_item_id IN(${_iPh2}) and network_id = $${infrastructures.length + 1}`,
                            ["infra_item_id"]
                        ),
                        [...infrastructures, networkId]
                    );
                })(),
                (() => {
                    const _iPh3 = infrastructures.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.infrastructureRepository.execute(
                        Util.buildArrayQuery(
                            "InfraNetwork",
                            `infra_item_id IN(${_iPh3}) group by infra_item_id`,
                            ["infra_item_id", "count(infra_item_id)::integer"]
                        ),
                        [...infrastructures]
                    );
                })()
            ]);

            let infraList = result[0];
            let venueList = [] as any;
            let attachedNetworkList = result[1];

            result[0].map((infra: any) => {
                venueList.push(infra.venue_id);
            })

            let venueNetList = [] as any;
            if (venueList.length > 0) {
                const _vPh2 = venueList.map((_: any, i: number) => `$${i + 1}`).join(',');
                venueNetList = await this.attachedNetworkRepository.execute(
                    Util.buildArrayQuery(
                        "AttachedNetwork",
                        `venueid IN(${_vPh2}) group by venue_id`,
                        ["venueid as venue_id", "count(venueid)::integer"]
                    ),
                    venueList
                )
            }

            let allInfraNetList = result[2].reduce((acc: any, item: any) => {
                acc.set(item.infra_item_id, item.count);
                return acc;
            }, new Map());

            let venueListSet = venueNetList.reduce((acc: any, item: any) => {
                acc.set(item.venue_id, item.count);
                return acc;
            }, new Map());

            let updateInfraListSet = attachedNetworkList.reduce(
                (acc: any, item: any) => {
                    acc.set(item.infra_item_id, item.infra_item_id);
                    return acc;
                },
                new Map()
            );
            var infraListSet = infraList.reduce((acc: any, item: any) => {
                if (updateInfraListSet.has(item.infra_item_id)) {
                    item.updateNet = true;
                }
                acc.set(item.infra_item_id, item);
                return acc;
            }, new Map());

            if (infrastructures.length != infraList.length) {
                const notFoundInfra = infrastructures.reduce((acc: any, item: any) => {
                    if (infraListSet.has(item) == false) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            } else {
                let createNetworkList = infrastructures.filter((item: any) => {
                    return !updateInfraListSet.has(item);
                });

                if (!createNetworkList.length) {
                    return Array.from(infraListSet.values());
                }

                let attachedNoNetworkList =
                    await this.infrastructureRepository.execute(
                        `select infra_item_id, count(infra_item_id)::integer from public."Network" network inner join
              (select network_id,infra_item_id from public."InfraNetwork" where infra_item_id in (${createNetworkList.map((_: any, i: number) => `$${i + 3}`).join(',')})) net
              on network.network_id = net.network_id where network.network_name != $1 and
              network.is_active = true and network.org_id = $2 group by infra_item_id`,
                        [networkName, orgId, ...createNetworkList]
                    );
                let attachedNoNetworkListSet = attachedNoNetworkList.reduce(
                    (acc: any, item: any) => {
                        acc.set(item.infra_item_id, item.count);
                        return acc;
                    },
                    new Map()
                );

                let finalInfraList = infraList.reduce((acc: any, item: any) => {

                    let venueCount = venueListSet.get(item.venue_id) ? venueListSet.get(item.venue_id) : 0;

                    if (attachedNoNetworkListSet.has(item.infra_item_id)) {
                        item.net = attachedNoNetworkListSet.get(item.infra_item_id) + venueCount;
                    } else {
                        item.net = (allInfraNetList.get(item.infra_item_id) ? allInfraNetList.get(item.infra_item_id) : 0) + venueCount;
                    }


                    acc.set(item.infra_item_id, item);
                    return acc;

                }, new Map());


                return Array.from(finalInfraList.values());
            }
        } catch (e) {
            throw e;
            return null;
        }
    }

    async combineWiredVenuesWithNetwork(
        wiredVenues: any[],
        orgId: number,
        networkServiceType: string,
        builtIn: boolean = false
    ) {
        try {
            if (
                !wiredVenues ||
                (Array.isArray(wiredVenues) && !wiredVenues.length) ||
                !orgId
            ) {
                return null;
            }

            this.info(`combineWiredVenuesWithNetwork: Combining wired venues with network for orgId: ${orgId} and networkServiceType: ${networkServiceType}`);

            // Extract unique venue IDs
            const venueIds = Array.from(new Set(wiredVenues.map((item: any) => item.venueId)));

            // Query venues
            const _venuePh = venueIds.map((_: any, i: number) => `$${i + 1}`).join(',');
            const venueList = await this.venueRepository.execute(
                Util.buildArrayQuery(
                    "Venue",
                    `venue_id IN(${_venuePh}) and org_id = $${venueIds.length + 1} and is_active = true`,
                    ["venue_id", "name"]
                ),
                [...venueIds, orgId]
            );

            if (venueIds.length !== venueList.length) {
                const notFoundVenues = venueIds.reduce((acc: any, item: any) => {
                    if (!venueList.find((venue: any) => venue.venue_id === item)) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundVenues.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            // Check for port conflicts with other ACCESS networks (only if current network is ACCESS type)
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            let conflictingPorts: any[] = [];

            if (isAccessNetwork) {
                // Get all port mappings for these venues from VenueNetworkPortMapping
                const allVenuePortMappings = await this.venueRepository.execute(
                    `SELECT vnpm.venue_id, vnpm.infra_type_id, vnpm.port_id, vnpm.network_id, n.network_name, n.network_service_type, n.built_in
                       FROM public."VenueNetworkPortMapping" vnpm
                       INNER JOIN public."Network" n ON vnpm.network_id = n.network_id
                       WHERE vnpm.venue_id = ANY($2::int[])
                         AND n.is_active = true
                         AND n.org_id = $1`,
                    [orgId, venueIds]
                );

                // Get all port mappings for infras in these venues from WiredPortNetworkMapping
                const allWiredPortMappings = await this.venueRepository.execute(
                    `SELECT inf.venue_id, inf.infra_type_id, wpnm.port_id, wpnm.network_id, n.network_name, n.network_service_type, n.built_in
                       FROM public."WiredPortNetworkMapping" wpnm
                       INNER JOIN public."Infrastructure" inf ON wpnm.infra_item_id = inf.infra_item_id
                       INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
                       WHERE inf.venue_id = ANY($2::int[])
                         AND n.is_active = true
                         AND n.org_id = $1`,
                    [orgId, venueIds]
                );

                const allPortMappings = [...(allVenuePortMappings as any[]), ...(allWiredPortMappings as any[])];

                // Determine AP infra type IDs to distinguish AP vs switch
                const apInfraTypeIds = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

                // Precompute an index for fast lookup by venue_id|infra_type_id|port_id
                // Store all access network mappings; built_in filtering applied during lookup
                const portMappingIndex = new Map<string, any[]>();
                (allPortMappings as any[]).forEach((mapping: any) => {
                    if (ACCESS_NETWORK_SERVICE_TYPES.includes(mapping.network_service_type)) {
                        const key = `${mapping.venue_id}|${mapping.infra_type_id}|${mapping.port_id}`;
                        if (!portMappingIndex.has(key)) {
                            portMappingIndex.set(key, []);
                        }
                        portMappingIndex.get(key)!.push(mapping);
                    }
                });

                // Check for conflicts:
                // AP ports: no built_in exclusion — only one access network per port.
                // Switch ports + requesting network is built-in: no built_in exclusion.
                // Switch ports + requesting network is non-built-in: exclude built-in mappings (existing behaviour).
                wiredVenues.forEach((item: any) => {
                    (item.infraTypes || []).forEach((infraType: any) => {
                        const isAP = apInfraTypeIds.includes(infraType.infraTypeId);
                        const skipBuiltInFilter = isAP || builtIn;

                        // If infraType has portIds array, check each portId
                        if (Array.isArray(infraType.portIds)) {
                            infraType.portIds.forEach((portId: number) => {
                                const key = `${item.venueId}|${infraType.infraTypeId}|${portId}`;
                                const mappings = portMappingIndex.get(key) || [];
                                const existingMapping = mappings.find((m: any) => skipBuiltInFilter || !m.built_in);
                                if (existingMapping) {
                                    const venueInfo = venueList.find((v: any) => v.venue_id === item.venueId);
                                    conflictingPorts.push({
                                        venueId: item.venueId,
                                        venueName: venueInfo?.name || item.venueId,
                                        infraTypeId: infraType.infraTypeId,
                                        portId: portId,
                                        existingNetworkId: existingMapping.network_id,
                                        existingNetworkName: existingMapping.network_name
                                    });
                                }
                            });
                        }
                    });
                });

                if (conflictingPorts.length > 0) {
                    const errorDetails = conflictingPorts.map((conflict: any) =>
                        `Venue '${conflict.venueName}' infraTypeId ${conflict.infraTypeId} port ${conflict.portId} (assigned to '${conflict.existingNetworkName}')`
                    ).join('; ');
                    Util.throwCustomError(
                        409,
                        `${ErrorMessage.PORT_ALREADY_ASSIGNED}: ${errorDetails}`,
                        ErrorCode.PORT_ALREADY_ASSIGNED
                    );
                }
            }

            // Check venue-level permissions
            const allowedVenues = await this.getVerifiedVenues(orgId, this.currentUser.permissionId, this.currentUser.allVenues);

            const permissionVenue: string[] = [];
            const validVenues: any[] = [];

            venueList.forEach((venue: any) => {
                if (!allowedVenues.includes(venue.venue_id)) {
                    permissionVenue.push(venue.name);
                } else {
                    const wiredItem = wiredVenues.find((w: any) => w.venueId === venue.venue_id);
                    validVenues.push({
                        venueId: venue.venue_id,
                        venueName: venue.name,
                        infraTypes: wiredItem?.infraTypes || []
                    });
                }
            });

            this.info(`combineWiredVenuesWithNetwork: Result: ${JSON.stringify({ validVenues, permissionVenue, conflictingPorts })}`);

            return {
                validVenues,
                permissionVenue,
                conflictingPorts
            };
        } catch (e) {
            throw e;
        }
    }

    createUniqueDomainIdentifier(logPrefix: string = '') {

        try {

            const charSet = "ABCDEF0123456789";
            const length = charSet.length;

            let uniqueIdentifier = "";
            for (let i = 0; i < 4; i++) {
                uniqueIdentifier += charSet.charAt(Math.floor(Math.random() * length));
            }

            this.infoWithPrefix(logPrefix, `createUniqueDomainIdentifier: unique domain identifier:${uniqueIdentifier}`);
            return uniqueIdentifier;

        } catch (e) {
            this.errorWithPrefix(
                logPrefix,
                `createUniqueDomainIdentifier: Error while building domain identifier :  `, e
            );
            Util.throwInternalError(e);
        }

    }

    async updateVenuewithNetwork(venues: any, orgId: number, networkId: number, networkName: string) {
        try {
            if (
                !venues ||
                (venues && Array.isArray(venues) && !venues.length) ||
                !orgId
            ) {
                return null;
            }

            venues = Array.from(new Set(venues));
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const result = await Promise.all([
                (() => {
                    const _vPh = venues.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.venueRepository.execute(
                        Util.buildArrayQuery(
                            "Venue",
                            `venue_id IN(${_vPh}) and org_id = $${venues.length + 1} and is_active = true`,
                            ["venue_id", "name"]
                        ),
                        [...venues, orgId]
                    );
                })(),
                (() => {
                    const _vPh2 = venues.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.attachedNetworkRepository.execute(
                        Util.buildArrayQuery(
                            "AttachedNetwork",
                            `venueid IN(${_vPh2}) and networkid = $${venues.length + 1}`,
                            ["venueid as venue_id"]
                        ),
                        [...venues, networkId]
                    );
                })(),
                this.infrastructureRepository.find({
                    where: {
                        venueId: {inq: venues},
                        isActive: true,
                        orgId: orgId,
                        infraTypeId: {inq: AP}
                    }
                }),
                (() => {
                    const _vPh3 = venues.map((_: any, i: number) => `$${i + 1}`).join(',');
                    return this.attachedNetworkRepository.execute(
                        Util.buildArrayQuery(
                            "AttachedNetwork",
                            `venueid IN(${_vPh3}) group by venue_id`,
                            ["venueid as venue_id", "count(venueid)::integer"]
                        ),
                        [...venues]
                    );
                })()
            ]);

            let venueList = result[0];
            let attachedNetworkList = result[1];
            let infraList = result[2];

            let attachedInfraNetworkList = [] as any;

            if (infraList.length) {
                const _infraIds2 = infraList.map((value: any) => value.infraItemId);
                const _iPh4 = _infraIds2.map((_: any, i: number) => `$${i + 1}`).join(',');
                attachedInfraNetworkList = await this.infrastructureRepository.execute(
                    Util.buildArrayQuery(
                        "InfraNetwork",
                        `infra_item_id IN(${_iPh4}) and network_id != $${_infraIds2.length + 1} group by infra_item_id`,
                        ["infra_item_id", "count(infra_item_id)::integer"]
                    ),
                    [..._infraIds2, networkId]
                )
            }

            let infraNetListSet = attachedInfraNetworkList.reduce((acc: any, item: any) => {
                acc.set(item.infra_item_id, item.count);
                return acc;
            }, new Map())

            let updateVenueListSet = attachedNetworkList.reduce(
                (acc: any, item: any) => {
                    acc.set(item.venue_id, item.venue_id);
                    return acc;
                },
                new Map()
            );

            let venueNetListSet = result[3].reduce(
                (acc: any, item: any) => {
                    acc.set(item.venue_id, item.count);
                    return acc;
                },
                new Map()
            );

            let venueListSet = venueList.reduce((acc: any, item: any) => {
                if (updateVenueListSet.has(item.venue_id)) {
                    item.updateNet = true;
                }
                acc.set(item.venue_id, item);
                return acc;
            }, new Map());

            if (venues.length != venueList.length) {
                const notFoundVenue = venues.reduce((acc: any, item: any) => {
                    if (venueListSet.has(item) == false) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundVenue.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            } else {
                let createNetworkList = venues.filter((item: any) => {
                    return !updateVenueListSet.has(item);
                });

                if (!createNetworkList.length) {

                    let infraListSet = infraList.reduce((acc: any, item: any) => {

                        let venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;

                        if (infraNetListSet.has(item.infraItemId)) {
                            item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
                        } else {
                            item.net = venueCount;
                        }
                        acc.set(item.infraItemId, item);
                        return acc;

                    }, new Map());

                    return {
                        venues: Array.from(venueListSet.values()),
                        infrastructures: Array.from(infraListSet.values()),
                    };
                }

                let attachedNoNetworkList =
                    await this.attachedNetworkRepository.execute(
                        `select venueid as venue_id, count(venueid)::integer from public."Network" network
                  inner join (select networkid,venueid from public."AttachedNetwork" where venueid in (${createNetworkList.map((_: any, i: number) => `$${i + 3}`).join(',')})) net
                  on network.network_id = net.networkid where network.network_name != $1
                  and network.is_active = true and network.org_id = $2 group by venue_id`,
                        [networkName, orgId, ...createNetworkList]
                    );
                let attachedNoNetworkListSet = attachedNoNetworkList.reduce(
                    (acc: any, item: any) => {
                        acc.set(item.venue_id, item.count);
                        return acc;
                    },
                    new Map()
                );

                let finalvenues = Array.from(venueListSet.values()).map((item: any) => {
                    if (attachedNoNetworkListSet.has(item.venue_id)) {
                        item.net = attachedNoNetworkListSet.get(item.venue_id);
                    } else {
                        item.net = 0;
                    }
                    return item;
                })

                let infraListSet = infraList.reduce((acc: any, item: any) => {

                    let venueCount = 0;

                    if (createNetworkList.includes(item.venueId)) {
                        venueCount = attachedNoNetworkListSet.get(item.venueId) ? attachedNoNetworkListSet.get(item.venueId) : 0;
                    } else {
                        venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;
                    }

                    if (infraNetListSet.has(item.infraItemId)) {
                        item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
                    } else {
                        item.net = venueCount;
                    }
                    acc.set(item.infraItemId, item);
                    return acc;

                }, new Map());


                return {
                    venues: finalvenues,
                    infrastructures: Array.from(infraListSet.values())
                };
            }
        } catch (e) {
            throw e;
            return null;
        }
    }

    async updateWiredInfrawithNetwork(wiredInfrastructure: any[], orgId: number, networkId: number, networkName: string, networkServiceType: string, builtIn: boolean = false) {
        try {
            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length) ||
                !orgId
            ) {
                return null;
            }

            // Extract unique infrastructure IDs
            const infraItemIds = Array.from(new Set(wiredInfrastructure.map((item: any) => item.infraItemId)));

            // Query switch infrastructures
            const _infraPh2 = infraItemIds.map((_: any, i: number) => `$${i + 1}`).join(',');
            const infraList = await this.infrastructureRepository.execute(
                Util.buildArrayQuery(
                    "Infrastructure",
                    `infra_item_id IN(${_infraPh2}) and org_id = $${infraItemIds.length + 1} and is_active = true`,
                    ["infra_item_id", "infra_display_name", "venue_id", "infra_type_id"]
                ),
                [...infraItemIds, orgId]
            );

            if (infraItemIds.length !== infraList.length) {
                const notFoundInfra = infraItemIds.reduce((acc: any, item: any) => {
                    if (!infraList.find((infra: any) => infra.infra_item_id === item)) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            // Validate ports exist
            const portValidationPromises = wiredInfrastructure.map(async (item: any) => {
                const existingPorts = await this.wiredPortsRepository.execute(
                    Util.buildArrayQuery(
                        "WiredPorts",
                        `infra_item_id = $1`,
                        ["port_id"]
                    ),
                    [item.infraItemId]
                );
                const existingPortIds = existingPorts.map((p: any) => p.port_id);
                const invalidPorts = item.portIds.filter((portId: number) => !existingPortIds.includes(portId));

                if (invalidPorts.length > 0) {
                    const infraInfo = infraList.find((i: any) => i.infra_item_id === item.infraItemId);
                    return {
                        infraItemId: item.infraItemId,
                        infraDisplayName: infraInfo?.infra_display_name || item.infraItemId,
                        invalidPorts
                    };
                }
                return null;
            });

            const portValidationResults = await Promise.all(portValidationPromises);
            const invalidPortsData = portValidationResults.filter(Boolean);

            if (invalidPortsData.length > 0) {
                const errorDetails = invalidPortsData.map((data: any) =>
                    `Switch '${data.infraDisplayName}' ports [${data.invalidPorts.join(', ')}]`
                ).join('; ');
                Util.throwCustomError(
                    404,
                    `${ErrorMessage.WIRED_PORT_NOT_FOUND}: ${errorDetails}`,
                    ErrorCode.WIRED_PORT_NOT_FOUND
                );
            }

            // Get current port mappings for this network
            const currentMappings = await this.infrastructureRepository.execute(
                `SELECT wpnm.infra_item_id, wpnm.port_id
             FROM public."WiredPortNetworkMapping" wpnm
             WHERE wpnm.network_id = $1
               AND wpnm.infra_item_id IN (${infraItemIds.map((_: any, i: number) => `$${i + 2}`).join(',')})`,
                [networkId, ...infraItemIds]
            );

            // Check for conflicts with other ACCESS networks (excluding current network)
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            let conflictingPorts: any[] = [];

            if (isAccessNetwork) {
                const allPortMappings = await this.infrastructureRepository.execute(
                    `SELECT wpnm.infra_item_id, wpnm.port_id, wpnm.network_id, n.network_name, n.network_service_type, n.built_in
               FROM public."WiredPortNetworkMapping" wpnm
               INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
               WHERE wpnm.infra_item_id IN (${infraItemIds.map((_: any, i: number) => `$${i + 1}`).join(',')})
                 AND wpnm.network_id != $${infraItemIds.length + 1}
                 AND n.is_active = true
                 AND n.org_id = $${infraItemIds.length + 2}`,
                    [...infraItemIds, networkId, orgId]
                );

                // Determine AP infra type IDs to distinguish AP vs switch
                const apInfraTypeIds = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

                // Check for conflicts:
                // AP ports: no built_in exclusion — only one access network per port.
                // Switch ports + requesting network is built-in: no built_in exclusion.
                // Switch ports + requesting network is non-built-in: exclude built-in mappings (existing behaviour).
                wiredInfrastructure.forEach((item: any) => {
                    const infraInfo = infraList.find((i: any) => i.infra_item_id === item.infraItemId);
                    const isAP = apInfraTypeIds.includes(infraInfo?.infra_type_id);
                    const skipBuiltInFilter = isAP || builtIn;

                    item.portIds.forEach((portId: number) => {
                        const existingMapping = allPortMappings.find(
                            (mapping: any) =>
                                mapping.infra_item_id === item.infraItemId &&
                                mapping.port_id === portId &&
                                ACCESS_NETWORK_SERVICE_TYPES.includes(mapping.network_service_type) &&
                                (skipBuiltInFilter || !mapping.built_in)
                        );

                        if (existingMapping) {
                            conflictingPorts.push({
                                infraItemId: item.infraItemId,
                                infraDisplayName: infraInfo?.infra_display_name || item.infraItemId,
                                portId: portId,
                                existingNetworkId: existingMapping.network_id,
                                existingNetworkName: existingMapping.network_name
                            });
                        }
                    });
                });

                if (conflictingPorts.length > 0) {
                    const errorDetails = conflictingPorts.map((conflict: any) =>
                        `Infra '${conflict.infraDisplayName}' port ${conflict.portId} (assigned to '${conflict.existingNetworkName}')`
                    ).join('; ');
                    Util.throwCustomError(
                        409,
                        `${ErrorMessage.PORT_ALREADY_ASSIGNED}: ${errorDetails}`,
                        ErrorCode.PORT_ALREADY_ASSIGNED
                    );
                }
            }

            // Categorize into create/update
            const currentMappingsSet = new Set(
                currentMappings.map((m: any) => `${m.infra_item_id}-${m.port_id}`)
            );

            const createWiredInfra: any[] = [];
            const updateWiredInfra: any[] = [];

            wiredInfrastructure.forEach((item: any) => {
                const hasExisting = item.portIds.some((portId: number) =>
                    currentMappingsSet.has(`${item.infraItemId}-${portId}`)
                );

                if (hasExisting) {
                    updateWiredInfra.push(item);
                } else {
                    createWiredInfra.push(item);
                }
            });

            // Check venue-level permissions
            const venueIds = infraList.map((infra: any) => infra.venue_id);
            const allowedVenues = await this.getVerifiedVenues(orgId, this.currentUser.permissionId, this.currentUser.allVenues);

            const permissionInfra: string[] = [];
            const validCreateInfrastructures: any[] = [];
            const validUpdateInfrastructures: any[] = [];

            createWiredInfra.forEach((wiredItem: any) => {
                const infra = infraList.find((i: any) => i.infra_item_id === wiredItem.infraItemId);
                if (infra) {
                    if (!allowedVenues.includes(infra.venue_id)) {
                        permissionInfra.push(infra.infra_display_name);
                    } else {
                        validCreateInfrastructures.push({
                            infraItemId: infra.infra_item_id,
                            infraDisplayName: infra.infra_display_name,
                            venueId: infra.venue_id,
                            portIds: wiredItem.portIds
                        });
                    }
                }
            });

            updateWiredInfra.forEach((wiredItem: any) => {
                const infra = infraList.find((i: any) => i.infra_item_id === wiredItem.infraItemId);
                if (infra) {
                    if (!allowedVenues.includes(infra.venue_id)) {
                        permissionInfra.push(infra.infra_display_name);
                    } else {
                        validUpdateInfrastructures.push({
                            infraItemId: infra.infra_item_id,
                            infraDisplayName: infra.infra_display_name,
                            venueId: infra.venue_id,
                            portIds: wiredItem.portIds
                        });
                    }
                }
            });

            return {
                createInfrastructures: validCreateInfrastructures,
                updateInfrastructures: validUpdateInfrastructures,
                permissionInfra,
                conflictingPorts
            };
        } catch (e) {
            throw e;
            return null;
        }
    }

    async updateWiredVenuesWithNetwork(
        wiredVenues: any[],
        orgId: number,
        networkId: number,
        networkServiceType: string,
        builtIn: boolean = false
    ) {
        try {
            if (
                !wiredVenues ||
                (Array.isArray(wiredVenues) && !wiredVenues.length) ||
                !orgId
            ) {
                return null;
            }

            // Extract unique venue IDs
            const venueIds = Array.from(new Set(wiredVenues.map((item: any) => item.venueId)));

            // Query venues
            const _venuePh = venueIds.map((_: any, i: number) => `$${i + 1}`).join(',');
            const venueList = await this.venueRepository.execute(
                Util.buildArrayQuery(
                    "Venue",
                    `venue_id IN(${_venuePh}) and org_id = $${venueIds.length + 1} and is_active = true`,
                    ["venue_id", "name"]
                ),
                [...venueIds, orgId]
            );

            if (venueIds.length !== venueList.length) {
                const notFoundVenues = venueIds.reduce((acc: any, item: any) => {
                    if (!venueList.find((venue: any) => venue.venue_id === item)) {
                        acc.push(item);
                    }
                    return acc;
                }, []);
                Util.throwCustomError(
                    404,
                    `${notFoundVenues.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            // Get current port mappings for this network
            const currentMappings = await this.venueRepository.execute(
                `SELECT vnpm.venue_id, vnpm.infra_type_id, vnpm.port_id
                         FROM public."VenueNetworkPortMapping" vnpm
                         WHERE vnpm.network_id = $1
                           AND vnpm.venue_id IN (${venueIds.map((_: any, i: number) => `$${i + 2}`).join(',')})`,
                [networkId, ...venueIds]
            );

            // Check for conflicts with other ACCESS networks (excluding current network)
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            let conflictingPorts: any[] = [];

            if (isAccessNetwork) {
                const allPortMappings = await this.venueRepository.execute(
                    `SELECT vnpm.venue_id, vnpm.infra_type_id, vnpm.port_id, vnpm.network_id, n.network_name, n.network_service_type, n.built_in
                             FROM public."VenueNetworkPortMapping" vnpm
                             INNER JOIN public."Network" n ON vnpm.network_id = n.network_id
                             WHERE vnpm.venue_id IN (${venueIds.map((_: any, i: number) => `$${i + 1}`).join(',')})
                               AND vnpm.network_id != $${venueIds.length + 1}
                               AND n.is_active = true
                               AND n.org_id = $${venueIds.length + 2}`,
                    [...venueIds, networkId, orgId]
                );

                // Determine AP infra type IDs to distinguish AP vs switch
                const apInfraTypeIds = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

                // Check for conflicts:
                // AP ports: no built_in exclusion — only one access network per port.
                // Switch ports + requesting network is built-in: no built_in exclusion.
                // Switch ports + requesting network is non-built-in: exclude built-in mappings (existing behaviour).
                wiredVenues.forEach((item: any) => {
                    (item.infraTypes || []).forEach((infraType: any) => {
                        const isAP = apInfraTypeIds.includes(infraType.infraTypeId);
                        const skipBuiltInFilter = isAP || builtIn;

                        // If infraType has portIds array, check each portId
                        if (Array.isArray(infraType.portIds)) {
                            infraType.portIds.forEach((portId: number) => {
                                const existingMapping = allPortMappings.find(
                                    (mapping: any) =>
                                        mapping.venue_id === item.venueId &&
                                        mapping.infra_type_id === infraType.infraTypeId &&
                                        mapping.port_id === portId &&
                                        ACCESS_NETWORK_SERVICE_TYPES.includes(mapping.network_service_type) &&
                                        (skipBuiltInFilter || !mapping.built_in)
                                );
                                if (existingMapping) {
                                    const venueInfo = venueList.find((v: any) => v.venue_id === item.venueId);
                                    conflictingPorts.push({
                                        venueId: item.venueId,
                                        venueName: venueInfo?.name || item.venueId,
                                        infraTypeId: infraType.infraTypeId,
                                        portId: portId,
                                        existingNetworkId: existingMapping.network_id,
                                        existingNetworkName: existingMapping.network_name
                                    });
                                }
                            });
                        }
                    });
                });

                if (conflictingPorts.length > 0) {
                    const errorDetails = conflictingPorts.map((conflict: any) =>
                        `Venue '${conflict.venueName}' infraTypeId ${conflict.infraTypeId} port ${conflict.portId} (assigned to '${conflict.existingNetworkName}')`
                    ).join('; ');
                    Util.throwCustomError(
                        409,
                        `${ErrorMessage.PORT_ALREADY_ASSIGNED}: ${errorDetails}`,
                        ErrorCode.PORT_ALREADY_ASSIGNED
                    );
                }
            }

            // Categorize into create/update
            const currentMappingsSet = new Set(
                currentMappings.map((m: any) => `${m.venue_id}-${m.infra_type_id}-${m.port_id}`)
            );

            const createWiredVenues: any[] = [];
            const updateWiredVenues: any[] = [];

            wiredVenues.forEach((item: any) => {
                const hasExisting = (item.infraTypes || []).some((infraType: any) =>
                    (infraType.portIds || []).some((portId: number) =>
                        currentMappingsSet.has(`${item.venueId}-${infraType.infraTypeId}-${portId}`)
                    )
                );
                if (hasExisting) {
                    updateWiredVenues.push(item);
                } else {
                    createWiredVenues.push(item);
                }
            });

            // Check venue-level permissions
            const allowedVenues = await this.getVerifiedVenues(orgId, this.currentUser.permissionId, this.currentUser.allVenues);

            const permissionVenue: string[] = [];
            const validCreateVenues: any[] = [];
            const validUpdateVenues: any[] = [];

            createWiredVenues.forEach((wiredItem: any) => {
                const venue = venueList.find((v: any) => v.venue_id === wiredItem.venueId);
                if (venue) {
                    if (!allowedVenues.includes(venue.venue_id)) {
                        permissionVenue.push(venue.name);
                    } else {
                        validCreateVenues.push({
                            venueId: venue.venue_id,
                            venueName: venue.name,
                            infraTypes: wiredItem.infraTypes
                        });
                    }
                }
            });

            updateWiredVenues.forEach((wiredItem: any) => {
                const venue = venueList.find((v: any) => v.venue_id === wiredItem.venueId);
                if (venue) {
                    if (!allowedVenues.includes(venue.venue_id)) {
                        permissionVenue.push(venue.name);
                    } else {
                        validUpdateVenues.push({
                            venueId: venue.venue_id,
                            venueName: venue.name,
                            infraTypes: wiredItem.infraTypes
                        });
                    }
                }
            });

            return {
                createVenues: validCreateVenues,
                updateVenues: validUpdateVenues,
                permissionVenue,
                conflictingPorts
            };
        } catch (e) {
            throw e;
            return null;
        }
    }

    async validateDeleteVenue(venues: any, networkId: number, identityId: any) {
        try {

            this.info(`validateDeleteVenue: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

            if (!venues || (Array.isArray(venues) && !venues.length)) {
                return [];
            }

            const nets = await this.attachedNetworkRepository.find({where: {venueId: {inq: venues}, networkId: networkId}});

            this.info(`validateDeleteVenue: user:${identityId} attached venues: ${JSON.stringify(nets)}`)

            venues = nets.map((network: any) => network.venueId);

            return venues;

        } catch (err) {
            this.error(
                `validateDeleteVenue: user:${identityId} Error while validating venues for network ${networkId} :  ${Util.stringifyError(err)}`
            );
        }
    }

    async validateDeleteInfra(infrastructures: any, networkId: number, identityId: any) {
        try {

            this.info(`validateDeleteInfra: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

            if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
                return [];
            }

            const nets = await this.infraNetworkRepository.find({where: {infraItemId: {inq: infrastructures}, networkId: networkId}});

            this.info(`validateDeleteInfra: user:${identityId} attached infras: ${JSON.stringify(nets)}`)

            infrastructures = nets.map((network: any) => network.infraItemId);

            return infrastructures;

        } catch (err) {
            this.error(
                `validateDeleteInfra: user:${identityId} Error while validating infras for network ${networkId} :  ${Util.stringifyError(err)}`
            );
        }
    }

    async validatePasspointCapabilities(orgId: number, configuration: any, identityId: any) {
        try {
            this.info(`validatePasspointCapabilities: user:${identityId} orgId:${orgId}`);

            // Check if passpoint configuration exists
            const hasPasspoint = configuration?.wireless?.passpoint;
            const hasAdvancedPasspoint = configuration?.wireless?.passpoint?.advanced;

            if (!hasPasspoint && !hasAdvancedPasspoint) {
                this.debug(`validatePasspointCapabilities: user:${identityId} No passpoint configuration found`);
                return; // No passpoint config, validation passes
            }

            // Fetch organization to check capabilities
            const org = await this.organizationRepository.findById(orgId);

            if (!org) {
                this.error(`validatePasspointCapabilities: user:${identityId} Organization not found: ${orgId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }

            // Validate basic passpoint capability
            if (hasPasspoint && !org.capabilities?.passpoint?.ok) {
                this.error(`validatePasspointCapabilities: user:${identityId} Passpoint validation failed for orgId: ${orgId}`);
                Util.throwCustomError(
                    403,
                    'Passpoint networks are not enabled for this organization.',
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            // Validate advanced passpoint capability
            if (hasAdvancedPasspoint && !org.capabilities?.advanced_passpoint?.ok) {
                this.error(`validatePasspointCapabilities: user:${identityId} Advanced Passpoint validation failed for orgId: ${orgId}`);
                Util.throwCustomError(
                    403,
                    'Advanced Passpoint networks are not enabled for this organization.',
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            this.debug(`validatePasspointCapabilities: user:${identityId} Passpoint capabilities validated successfully`);

        } catch (err) {
            // Re-throw custom errors
            if ((err as any).statusCode) {
                throw err;
            }
            this.error(
                `validatePasspointCapabilities: user:${identityId} Error while validating passpoint capabilities for orgId ${orgId}: ${Util.stringifyError(err)}`
            );
            throw err;
        }
    }

    async validateMultiPassphraseCapabilities(orgId: number, configuration: any, isShastaAdmin: boolean | undefined, identityId: any) {
        try {
            const isMultiPassphrase = configuration?.wireless?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE;

            if (!isMultiPassphrase) {
                return;
            }

            if (isShastaAdmin) {
                this.debug(`validateMultiPassphraseCapabilities: user:${identityId} is padmin, skipping capability check`);
                return;
            }

            const org = await this.organizationRepository.findById(orgId);

            if (!org) {
                this.error(`validateMultiPassphraseCapabilities: user:${identityId} Organization not found: ${orgId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }

            if (!org.capabilities?.multi_passphrase?.ok) {
                this.error(`validateMultiPassphraseCapabilities: user:${identityId} Multi-passphrase validation failed for orgId: ${orgId}`);
                Util.throwCustomError(
                    403,
                    'Multi-passphrase networks are not enabled for this organization.',
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            this.debug(`validateMultiPassphraseCapabilities: user:${identityId} Multi-passphrase capabilities validated successfully`);

        } catch (err) {
            if ((err as any).statusCode) {
                throw err;
            }
            this.error(
                `validateMultiPassphraseCapabilities: user:${identityId} Error while validating multi-passphrase capabilities for orgId ${orgId}: ${Util.stringifyError(err)}`
            );
            throw err;
        }
    }

    filterIdsFromMapping(wirelessVenues: any, venues: any, wirelessInfrastructures: any, infras: any, identityId: any) {
        try {

            this.info(`getIdsFromMapping: user:${identityId} wirelessVenues ${JSON.stringify(wirelessVenues)} venues:${JSON.stringify(venues)} wirelessInfrastructures: ${JSON.stringify(wirelessInfrastructures)} infras: ${JSON.stringify(infras)}`)

            wirelessInfrastructures = wirelessInfrastructures.filter((inf: any) => infras.includes(inf?.infraItemId));
            wirelessVenues = wirelessVenues.filter((ven: any) => venues.includes(ven?.venueId));

            this.info(`getIdsFromMapping: user:${identityId} filtered wirelessVenues ${JSON.stringify(wirelessVenues)} filtered wirelessInfrastructures: ${JSON.stringify(wirelessInfrastructures)}`)

            return {wirelessVenues, wirelessInfrastructures};

        } catch (err) {
            this.error(
                `getIdsFromMapping: user:${identityId} Error while getting ids from mapping :  ${Util.stringifyError(err)}`
            );
        }
    }

    private getVenueList(params: {venueId: number, children: number[], venueIds: string, includeChildren: boolean}): {venuelist: number[], proceed: boolean} {
        const {venueId, children, venueIds, includeChildren} = params;

        let venuelist = Util.toArray(venueIds);

        const _children = includeChildren ? [venueId, ...children] : [venueId];

        if (!venuelist?.length) {
            if (includeChildren) {
                return {venuelist: _children, proceed: true};
            }
            return {venuelist: _children, proceed: true};
        }

        const venue_set: Set<number> = new Set(_children);
        venuelist = Array.from(new Set(venuelist.filter((it: number) => venue_set.has(it))));
        return {venuelist, proceed: venuelist?.length > 0}
    }

    private async removeBuiltInNetworkAssociations(
        infraPortMappings: Array<{infraItemId: number, portIds: number[]}>,
        networkServiceType: string,
        identityId: any,
        txOptions?: any
    ): Promise<void> {
        try {
            // Only remove built-in associations if assigning an Access network type
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            const isBuiltInNetwork = BUILT_NETWORK_TYPES.includes(networkServiceType);
            if (!isAccessNetwork || isBuiltInNetwork) {
                this.debug(`removeBuiltInNetworkAssociations: Skipping built-in removal for non-Access network type: ${networkServiceType}`);
                return;
            }

            for (const mapping of infraPortMappings) {
                // Get all ports with built-in networks for this infrastructure
                const allBuiltInMappings = await this.wiredPortNetworkMappingRepository.execute(
                    `SELECT DISTINCT wpnm.port_id
                         FROM public."WiredPortNetworkMapping" wpnm
                         INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
                         WHERE wpnm.infra_item_id = $1
                           AND n.built_in = true
                           AND n.is_active = true
                           AND n.network_service_type IN ('AP_UPLINK', 'FABRIC')`,
                    [mapping.infraItemId],
                    txOptions
                ) as any[];

                const allPortsWithBuiltIn = new Set(allBuiltInMappings.map((m: any) => m.port_id));
                const portsToRemove = new Set(mapping.portIds);

                // Calculate remaining ports with built-in networks after removal
                const remainingPortsWithBuiltIn = Array.from(allPortsWithBuiltIn).filter(
                    portId => !portsToRemove.has(portId)
                );

                // Validate: at least one port must remain with built-in networks
                if (remainingPortsWithBuiltIn.length === 0 && allPortsWithBuiltIn.size > 0) {
                    this.error(
                        `removeBuiltInNetworkAssociations: Infrastructure ${mapping.infraItemId} - Cannot remove built-in networks from all ports. At least one port must remain associated with Fabric or AP Uplink networks.`
                    );

                    Util.throwCustomError(
                        400,
                        `Infrastructure ${mapping.infraItemId}: ` + ErrorMessage.ATLEAST_ONE_FABRIC_PORT_REQUIRED,
                        ErrorCode.ATLEAST_ONE_FABRIC_PORT_REQUIRED
                    );
                }

                // Get specific mappings to remove from the requested ports
                const portPh = mapping.portIds.map((_: any, i: number) => `$${i + 2}`).join(',');
                const existingMappings = await this.wiredPortNetworkMappingRepository.execute(
                    `SELECT wpnm.*, n.network_name, n.network_service_type, n.built_in
                         FROM public."WiredPortNetworkMapping" wpnm
                         INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
                         WHERE wpnm.infra_item_id = $1
                           AND wpnm.port_id IN (${portPh})
                           AND n.built_in = true
                           AND n.network_service_type IN ('AP_UPLINK', 'FABRIC')`,
                    [mapping.infraItemId, ...mapping.portIds],
                    txOptions
                ) as any[];

                for (const builtInMapping of existingMappings) {
                    this.info(`Removed built-in ${builtInMapping.network_service_type} network '${builtInMapping.network_name}' (ID: ${builtInMapping.network_id}) from switch ${mapping.infraItemId} port ${builtInMapping.port_id} by user ${identityId}`);

                    await this.wiredPortNetworkMappingRepository.deleteAll({
                        infraItemId: mapping.infraItemId,
                        portId: builtInMapping.port_id,
                        networkId: builtInMapping.network_id
                    }, txOptions);
                }
            }
        } catch (err) {
            this.error(`removeBuiltInNetworkAssociations: Error removing built-in networks: ${Util.stringifyError(err)}`);
            throw err;
        }
    }

    /**
      * Removes wired venue associations from VenueNetworkPortMapping for the specified venues and ports.
      * Used to clean up venue-level port assignments before assigning new networks.
      *
      * @param venuePortMappings Array of objects: {venueId: number, portIds: number[]}
      * @param networkServiceType Type of network being assigned (for validation)
      * @param identityId User identity performing the operation
      * @param txOptions Optional transaction options
      */
    async removeWiredVenueBuiltInAssociations(
        venuePortMappings: Array<{venueId: number, infraTypes: Array<{infraTypeId: number, portIds: number[]}>}>,
        networkServiceType: string,
        identityId: any,
        txOptions?: any
    ): Promise<void> {
        try {
            // Only remove associations for ACCESS network types
            const isAccessNetwork = ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType);
            if (!isAccessNetwork) {
                this.debug(`removeWiredVenueBuiltInAssociations: Skipping removal for non-Access network type: ${networkServiceType}`);
                return;
            }

            for (const mapping of venuePortMappings) {
                // Collect all portIds from infraTypes
                const portsToRemove = new Set(
                    (mapping.infraTypes || []).flatMap((it: any) => it.portIds)
                );

                // Get all ports with built-in networks for this venue
                const allBuiltInMappings = await this.venueNetworkPortMappingRepository.execute(
                    `SELECT DISTINCT vnpm.port_id
                         FROM public."VenueNetworkPortMapping" vnpm
                         INNER JOIN public."Network" n ON vnpm.network_id = n.network_id
                         WHERE vnpm.venue_id = $1
                           AND n.built_in = true
                           AND n.is_active = true
                           AND n.network_service_type IN ('AP_UPLINK', 'FABRIC')`,
                    [mapping.venueId]
                ) as any[];

                const allPortsWithBuiltIn = new Set(allBuiltInMappings.map((m: any) => m.port_id));

                // Calculate remaining ports with built-in networks after removal
                const remainingPortsWithBuiltIn = Array.from(allPortsWithBuiltIn).filter(
                    portId => !portsToRemove.has(portId)
                );

                // Validate: at least one port must remain with built-in networks
                if (remainingPortsWithBuiltIn.length === 0 && allPortsWithBuiltIn.size > 0) {
                    this.error(
                        `removeWiredVenueBuiltInAssociations: Venue ${mapping.venueId} - Cannot remove built-in networks from all ports. At least one port must remain associated with Fabric or AP Uplink networks.`
                    );

                    Util.throwCustomError(
                        400,
                        `Venue ${mapping.venueId}: ` + ErrorMessage.ATLEAST_ONE_FABRIC_PORT_REQUIRED,
                        ErrorCode.ATLEAST_ONE_FABRIC_PORT_REQUIRED
                    );
                }

                // Get specific mappings to remove from the requested ports
                if (portsToRemove.size > 0) {
                    const portsArr = Array.from(portsToRemove);
                    const portsPh = portsArr.map((_: any, i: number) => `$${i + 2}`).join(',');
                    const existingMappings = await this.venueNetworkPortMappingRepository.execute(
                        `SELECT vnpm.*, n.network_name, n.network_service_type, n.built_in
                             FROM public."VenueNetworkPortMapping" vnpm
                             INNER JOIN public."Network" n ON vnpm.network_id = n.network_id
                             WHERE vnpm.venue_id = $1
                               AND vnpm.port_id IN (${portsPh})
                               AND n.built_in = true
                               AND n.network_service_type IN ('AP_UPLINK', 'FABRIC')`,
                        [mapping.venueId, ...portsArr]
                    ) as any[];

                    for (const builtInMapping of existingMappings) {
                        this.info(`Removed built-in ${builtInMapping.network_service_type} network '${builtInMapping.network_name}' (ID: ${builtInMapping.network_id}) from venue ${mapping.venueId} port ${builtInMapping.port_id} by user ${identityId}`);

                        await this.venueNetworkPortMappingRepository.deleteAll({
                            venueId: mapping.venueId,
                            portId: builtInMapping.port_id,
                            networkId: builtInMapping.network_id
                        }, txOptions);
                    }
                }
            }
        } catch (err) {
            this.error(`removeWiredVenueBuiltInAssociations: Error removing venue associations: ${Util.stringifyError(err)}`);
            throw err;
        }
    }

    /**
     * Filters out wiredInfrastructure port assignments that are already covered by venue-level mappings in wiredVenues.
     * This prevents duplicate port assignments at both venue and infra level.
     *
     * @param wiredVenues Array of venue-level port assignments (each with venueId and infraTypes)
     * @param wiredInfrastructure Array of infra-level port assignments (each with infraItemId and portIds)
     * @returns Filtered wiredVenues and wiredInfrastructure arrays
     */
    async filterWiredInfrasInWiredVenues(
        wiredVenues: any[],
        wiredInfrastructure: any[]
    ): Promise<{wiredVenues: any[], wiredInfrastructure: any[]}> {
        try {
            this.info(`filterWiredInfrasInWiredVenues: Start filtering. wiredVenues: ${JSON.stringify(wiredVenues)}, wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)}`);

            // Only filter if both arrays are non-empty
            if (wiredVenues && wiredVenues.length > 0 && wiredInfrastructure && wiredInfrastructure.length > 0) {
                // Get infraTypeId and venueId for each infraItemId
                const infraItemIds = wiredInfrastructure.map((infra: any) => infra.infraItemId);
                const infraWithTypes = await this.infrastructureRepository.find({
                    where: {
                        infraItemId: {inq: infraItemIds},
                        isActive: true
                    },
                    fields: {infraItemId: true, infraTypeId: true, venueId: true}
                });

                this.info(`filterWiredInfrasInWiredVenues: Loaded infraWithTypes: ${JSON.stringify(infraWithTypes)}`);

                // Map infraItemId -> infraTypeId
                const infraTypeMap = new Map(
                    infraWithTypes.map((infra: any) => [infra.infraItemId, infra.infraTypeId])
                );

                // Build venue port mapping: venueId -> infraTypeId -> Set<portId>
                const venuePortMap = new Map<number, Map<number, Set<number>>>();
                wiredVenues.forEach((venueItem: any) => {
                    if (!venuePortMap.has(venueItem.venueId)) {
                        venuePortMap.set(venueItem.venueId, new Map());
                    }
                    const venueMap = venuePortMap.get(venueItem.venueId)!;

                    venueItem.infraTypes.forEach((infraType: any) => {
                        if (!venueMap.has(infraType.infraTypeId)) {
                            venueMap.set(infraType.infraTypeId, new Set());
                        }
                        infraType.portIds.forEach((portId: number) => {
                            venueMap.get(infraType.infraTypeId)!.add(portId);
                        });
                    });
                });

                this.info(`filterWiredInfrasInWiredVenues: Built venuePortMap: ${JSON.stringify([...venuePortMap])}`);

                // Filter out or modify infras based on venue port coverage
                const filteredWiredInfrastructure = wiredInfrastructure
                    .map((infra: any) => {
                        const infraTypeId = infraTypeMap.get(infra.infraItemId);
                        if (!infraTypeId) {
                            this.info(`filterWiredInfrasInWiredVenues: No infraTypeId for infraItemId ${infra.infraItemId}, keeping as is.`);
                            return infra;
                        }
                        // Find the venueId for this infra from infraWithTypes
                        const infraVenueObj = infraWithTypes.find((i: any) => i.infraItemId === infra.infraItemId);
                        const venueId = infraVenueObj?.venueId;
                        if (!venueId) {
                            this.info(`filterWiredInfrasInWiredVenues: No venueId for infraItemId ${infra.infraItemId}, keeping as is.`);
                            return infra;
                        }

                        // Check if this infra's venue has port mappings
                        const venueMap = venuePortMap.get(venueId);
                        if (!venueMap) {
                            this.info(`filterWiredInfrasInWiredVenues: No venueMap for venueId ${venueId}, keeping as is.`);
                            return infra;
                        }

                        // Check if this venue has mappings for this infraType
                        const venuePorts = venueMap.get(infraTypeId);
                        if (!venuePorts || venuePorts.size === 0) {
                            this.info(`filterWiredInfrasInWiredVenues: No venuePorts for infraTypeId ${infraTypeId} in venueId ${venueId}, keeping as is.`);
                            return infra;
                        }

                        // Filter out ports that are already in venue mappings
                        const remainingPorts = infra.portIds.filter(
                            (portId: number) => !venuePorts.has(portId)
                        );

                        if (remainingPorts.length === 0) {
                            this.info(`filterWiredInfrasInWiredVenues: All ports for infraItemId ${infra.infraItemId} are covered by venue-level mappings, removing.`);
                            return null;
                        }

                        if (remainingPorts.length < infra.portIds.length) {
                            this.info(`filterWiredInfrasInWiredVenues: Some ports for infraItemId ${infra.infraItemId} are covered by venue-level mappings, keeping only: ${JSON.stringify(remainingPorts)}`);
                        }

                        // Otherwise, return infra with only remaining ports
                        return {
                            ...infra,
                            portIds: remainingPorts
                        };
                    })
                    .filter((infra: any) => infra !== null);

                this.info(`filterWiredInfrasInWiredVenues: Filtered wiredInfrastructure: ${JSON.stringify(filteredWiredInfrastructure)}`);

                return {wiredVenues, wiredInfrastructure: filteredWiredInfrastructure};
            }

            // If nothing to filter, return as is
            this.info(`filterWiredInfrasInWiredVenues: No filtering needed, returning original arrays.`);
            return {wiredVenues, wiredInfrastructure};
        } catch (e) {
            this.error(`filterWiredInfrasInWiredVenues: Error filtering wired infras: ${Util.stringifyError(e)}`);
            // On error, return original arrays to avoid data loss
            return {wiredVenues, wiredInfrastructure};
        }
    }

}



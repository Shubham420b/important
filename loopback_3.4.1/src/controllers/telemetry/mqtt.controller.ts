import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, post, put, param, Request, response, RestBindings, requestBody, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { MqttMasterDBRepository } from "../../repositories/mqtt.repository";
import { Mqtt, mqttProperty, mqtttrendProperty, passwordMinLength, userNameMinLength } from "../../models/mqtt.model";
import { freqMultiDay, freqOneDay } from "../../constants";
import { OrgGraphQueryBuilder } from "../../services/datagrid/graph-queries";
const mqtt = require('mqtt');
const crypto = require('crypto');

const algorithm = 'aes-256-cbc';
const keyValue: any = process.env.AES_KEY || '';
const key: any = Buffer.from(keyValue, 'hex');
const ivValue: any = process.env.AES_IV || '';
const iv: any = Buffer.from(ivValue, 'hex');

export class MqttController extends BaseLogger {
    constructor(
        @repository(MqttMasterDBRepository) public mqttRepository: MqttMasterDBRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @post('/mqtt', {
        responses: {
            '201': {
                description: 'MQTT configuration created successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Mqtt',
                            description: 'Created MQTT configuration details',
                            type: 'object',
                            properties: mqttProperty
                        },
                    },
                }
            }
        },
        summary: "Create MQTT broker configuration for organization",
        description: `Creates a new MQTT broker configuration for an MSP organization, enabling secure message publishing to external MQTT brokers. Configuration includes broker connection details, TLS port, topic prefix, and optional authentication credentials.

**Purpose:**
Allows MSP administrators to configure MQTT integration for publishing telemetry data, alerts, and events to external message brokers. The configuration is scoped to the MSP level and applies to all child organizations.

**Key Validations:**
- Request body must be present and non-empty
- Business administrators cannot create MQTT configurations
- Organization must exist and be active in the system
- Organization cannot be of type Shasta (\`orgTypeId != 1\`)
- MQTT configuration must not already exist for the MSP organization (prevents duplicates)
- If \`userName\` is provided, \`password\` must also be provided (and vice versa)
- \`userName\` must be at least ${userNameMinLength} characters if provided
- \`password\` must be at least ${passwordMinLength} characters if provided
- Parent organization validation performed via \`verifyParent\`

**Auto-populated Fields:**
- \`orgId\`: Automatically set to the MSP organization ID (\`mspId\`) from the provided organization's hierarchy
- \`password\`: Encrypted using AES-256-CBC algorithm before storage
- \`createdAt\`: Set automatically by database
- \`updatedAt\`: Set automatically by database

**Required Fields:**
- \`enabled\` (boolean): Whether the MQTT integration is active
- \`brokerHost\` (string): MQTT broker hostname or IP address
- \`brokerTLSPort\` (number): TLS port number for secure MQTT connection
- \`topicPrefix\` (string): Prefix for all published MQTT topics
- \`orgId\` (number): Organization ID (will be converted to MSP ID internally)

**Optional Fields:**
- \`userName\` (string): MQTT broker authentication username (min ${userNameMinLength} chars)
- \`password\` (string): MQTT broker authentication password (min ${passwordMinLength} chars)

**Response:**
Returns the created MQTT configuration object with decrypted password. Includes:
- \`mqttId\`: Unique identifier for the configuration
- \`orgId\`: MSP organization ID
- \`enabled\`: Integration status
- \`brokerHost\`: MQTT broker address
- \`brokerTLSPort\`: TLS port number
- \`topicPrefix\`: Topic prefix string
- \`userName\`: Authentication username (if configured)
- \`password\`: Decrypted password (if configured)
- \`createdAt\`: Creation timestamp
- \`updatedAt\`: Last update timestamp

**Behavior:**
- **MSP Scoping**: Configuration is automatically associated with the MSP organization, not the child organization
- **Password Encryption**: Passwords are encrypted with AES-256-CBC before storage and decrypted in responses
- **Duplicate Prevention**: Returns 409 error if configuration already exists for the MSP
- **Hierarchy Resolution**: Automatically determines MSP ID from organization hierarchy
- **Database Constraint**: Uses unique constraint on \`orgId\` to prevent duplicates at database level

**Error Responses:**
- **400**: Missing request body, username/password mismatch (one provided without the other), or credentials below minimum length
- **403**: Business administrator attempting to create configuration, or Shasta organization type
- **404**: Organization not found or inactive
- **409**: MQTT configuration already exists for this MSP organization
- **500**: Database errors, encryption failures, or internal processing errors`,
    })
    @tags("APIs")
    async createMqtt(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttRequest",
                        type: "object",
                        required: ["enabled", "brokerHost", "brokerTLSPort", "topicPrefix", "orgId"],
                        properties: Util._objectWithoutProperties(mqttProperty, ['mqttId', 'createdAt', 'updatedAt'])
                    },
                },
            },
        })
        data: Omit<Mqtt, "orgId">

    ): Promise<any | null> {
        try {
            this.info(`createMqtt: Request Body: ${JSON.stringify(data)}`);

            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('createMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            let orgId = data.orgId
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ["orgId", "orgTypeId","mspId"] });
            if (!orgRes) {
                this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`createMqtt: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            // if (this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId) {
            //     Util.throwCustomError(403, ErrorMessage.MQTT_NOT_CONFIGURED, ErrorCode.MQTT_NOT_CONFIGURED)
            // }
            if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                this.error(`createMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_CONFIGURED}`);
                Util.throwCustomError(403, ErrorMessage.MQTT_CONFIGURED, ErrorCode.MQTT_CONFIGURED);
            }
            data = {...data,orgId: orgRes?.mspId}
            orgId = orgRes?.mspId;
            const res: any = await this.mqttRepository.findOne({ where: { orgId: orgId } });
            if (res) {
                this.error(`createMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_EXISTS}`);
                Util.throwCustomError(409, ErrorMessage.MQTT_EXISTS, ErrorCode.MQTT_EXISTS);
                return;
            }

            try {
                if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                    this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRE_NAME_PASSWORD,
                        ErrorCode.REQUIRE_NAME_PASSWORD,
                    )
                }

                if ((data.userName?.length < userNameMinLength) || (data.password?.length < passwordMinLength)) {
                    this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INCORRECT_MIN_LENGTH,
                        ErrorCode.INCORRECT_MIN_LENGTH,
                    )
                }

                if (data.password && data.password?.length > 0) {
                    const encrypted = this.encrypt(data.password);
                    data.password = encrypted.encryptedData;
                }

                const response = await this.mqttRepository.create(data);

                var result = response;
                if (result.password != null && result.password?.length > 0) {
                    result.password = this.decrypt(result.password);
                }

                return result;
            } catch (e) {
                this.error(`createMqtt: Error creating mqtt: `,e);
                let code = Util.extractErrorCode(e)
                if (code == '23505') {
                    Util.throwCustomError(409, ErrorMessage.MQTT_EXISTS, ErrorCode.MQTT_EXISTS);
                }
                throw e;
            }


        } catch (error: any) {
            this.error(`createMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/mqtt/{id}', {
        responses: {
            '201': {
                description: 'MQTT configuration updated successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Mqtt',
                            description: 'Updated MQTT configuration details',
                            type: 'object',
                            properties: mqttProperty
                        },
                    },
                }
            }
        },
        summary: "Update existing MQTT broker configuration",
        description: `Updates an existing MQTT broker configuration by its unique ID. Allows modification of broker connection settings, credentials, and integration status. Only updatable fields need to be provided in the request body.

**Purpose:**
Enables administrators to modify MQTT integration settings without recreating the entire configuration. Commonly used to update credentials, change broker endpoints, or enable/disable the integration.

**Key Validations:**
- Request body must be present and non-empty
- Request body must contain at least one field to update
- Business administrators cannot update MQTT configurations
- MQTT configuration with specified \`id\` must exist
- Organization associated with the configuration must exist and be active
- If \`userName\` is provided, \`password\` must also be provided (and vice versa)
- Non-empty \`userName\` must be at least ${userNameMinLength} characters
- Non-empty \`password\` must be at least ${passwordMinLength} characters
- Parent organization validation performed via \`verifyParent\`

**Auto-populated Fields:**
- \`updatedAt\`: Automatically set to current timestamp on update
- \`orgId\`: Automatically set to MSP organization ID if not provided
- \`password\`: Encrypted using AES-256-CBC algorithm before storage if provided

**Path Parameters:**
- \`id\` (integer, required): Unique MQTT configuration ID (\`mqttId\`) to update (must be >= 1)

**Updatable Fields:**
- \`enabled\` (boolean): Enable or disable the MQTT integration
- \`brokerHost\` (string): MQTT broker hostname or IP address
- \`brokerTLSPort\` (number): TLS port number for secure connection
- \`topicPrefix\` (string): Prefix for all published MQTT topics
- \`userName\` (string): MQTT authentication username (optional, min ${userNameMinLength} chars when non-empty)
- \`password\` (string): MQTT authentication password (optional, min ${passwordMinLength} chars when non-empty)

**Response:**
Returns the merged configuration object combining existing values with updates. Includes:
- All fields from \`mqttProperty\` schema
- \`password\`: Decrypted for response display
- \`updatedAt\`: New update timestamp
- \`orgId\`: MSP organization ID

**Behavior:**
- **Partial Updates**: Only fields provided in the request body are updated; others remain unchanged
- **Password Encryption**: New passwords are encrypted before storage and decrypted in response
- **MSP Scoping**: \`orgId\` is resolved to MSP ID if organization hierarchy changes
- **Empty String Handling**: Empty strings for \`userName\` or \`password\` bypass minimum length validation
- **Credential Pairing**: Username and password must both be provided or both be omitted
- **Timestamp Management**: \`updatedAt\` is automatically refreshed on every update

**Error Responses:**
- **400**: Missing request body, username/password mismatch, or credentials below minimum length (when non-empty)
- **403**: Business administrator attempting to update configuration
- **404**: MQTT configuration with specified \`id\` not found, or organization not found/inactive
- **422**: Empty request body (no fields to update)
- **500**: Database errors, encryption failures, or internal processing errors`,
    })
    @tags("APIs")
    async updateMqtt(
        @param({
            name: 'id',
            in: 'path',
            description: 'mqttId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        }) id: number,

        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttUpdateRequest",
                        type: "object",
                        properties: Util._objectWithProperties(mqttProperty, ["enabled", "brokerHost", "brokerTLSPort", "topicPrefix", "userName", "password"])
                    },
                },
            },
        })
        data: Mqtt

    ): Promise<any | null> {
        try {
            this.info(`updateMqtt: Request Body: ${JSON.stringify(data)}`);
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('updateMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (Object.keys(data).length == 0) {
                this.error(`updateMqtt: Mqtt details not found`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            const res: any = await this.mqttRepository.findOne({ where: { mqttId: id } });
            if (!res) {
                this.error(`${ErrorMessage.MQTT_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.MQTT_NOT_FOUND, ErrorCode.MQTT_NOT_FOUND);
                return;
            }

            const orgId = data.orgId || res.orgId;
            const orgRes : any = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ["orgId", "orgTypeId","mspId"] });
            if (!orgRes) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`updateMqtt: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            // if (this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId) {
            //     Util.throwCustomError(403, ErrorMessage.MQTT_NOT_CONFIGURED, ErrorCode.MQTT_NOT_CONFIGURED)
            // }

            if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.REQUIRE_NAME_PASSWORD,
                    ErrorCode.REQUIRE_NAME_PASSWORD,
                )
            }

            if ((data.userName !== "" && data.userName?.length < userNameMinLength) || (data.password !== "" && data.password?.length < passwordMinLength)) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INCORRECT_MIN_LENGTH,
                    ErrorCode.INCORRECT_MIN_LENGTH,
                )
            }

            if (data.password && data.password?.length > 0) {
                const encrypted = this.encrypt(data.password);
                data.password = encrypted.encryptedData;
            }

            data.updatedAt = new Date();
            data.orgId = orgRes?.mspId || res.orgId;
            await this.mqttRepository.updateById(id, data);

            var result = { ...res, ...data };
            if (result.password != null && result.password?.length > 0) {
                result.password = this.decrypt(result.password);
            }
            return result;
        } catch (error: any) {
            this.error(`updateMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/mqtt/test', {
        responses: {
            '201': {
                description: 'MQTT connection test completed',
                content: {
                    'application/json': {
                        schema: {
                            title: 'MqttTestResponse',
                            description: 'MQTT connection test result',
                            type: 'object',
                            properties: {
                                data: {
                                    type: 'string',
                                    description: 'Success message or null on failure',
                                    nullable: true
                                },
                                error: {
                                    type: 'object',
                                    nullable: true,
                                    properties: {
                                        message: { type: 'string', description: 'Error message' },
                                        code: { type: 'string', description: 'Error code' }
                                    }
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Test MQTT broker connection and credentials",
        description: `Validates MQTT broker connectivity by attempting to establish a secure TLS connection and publish a test message. Does not save the configuration. Returns success/failure status with detailed error information if connection fails.

**Purpose:**
Provides pre-configuration validation to ensure broker settings and credentials are correct before saving the MQTT configuration. Prevents configuration errors by testing the actual connection and message publishing capability.

**Key Validations:**
- Request body must be present and non-empty
- Business administrators cannot test MQTT connections
- If \`userName\` is provided, \`password\` must also be provided (and vice versa)
- \`userName\` must be at least ${userNameMinLength} characters if provided
- \`password\` must be at least ${passwordMinLength} characters if provided
- Connection attempt has 28-second timeout to comply with API gateway limits

**Required Fields:**
- \`brokerHost\` (string): MQTT broker hostname or IP address to test
- \`brokerTLSPort\` (number): TLS port number for secure MQTT connection
- \`topicPrefix\` (string): Topic prefix to use for test message publication

**Optional Fields:**
- \`userName\` (string): MQTT broker authentication username (min ${userNameMinLength} chars)
- \`password\` (string): MQTT broker authentication password (min ${passwordMinLength} chars, stored as plaintext for test)

**Excluded Fields:**
- \`mqttId\`: Not applicable for test endpoint
- \`createdAt\`: Not applicable for test endpoint
- \`updatedAt\`: Not applicable for test endpoint
- \`orgId\`: Not required for connection testing
- \`enabled\`: Not required for connection testing

**Response:**
Returns a test result object with two possible outcomes: Success or failure

**Behavior:**
- **Connection Test**: Establishes TLS connection to the specified broker and port
- **Message Publishing**: Publishes test message: \`"This is a test message"\` to the specified topic prefix
- **Timeout Protection**: Automatically disconnects after 28 seconds to prevent API gateway timeout
- **Random Client ID**: Generates unique client ID as \`mqttjs_<random_hex>\` for each test
- **Protocol**: Uses SSL/TLS protocol (\`protocol: 'ssl'\`)
- **No Persistence**: Test does not save configuration or credentials to database
- **Password Handling**: Password is used directly without encryption for testing purposes
- **Auto-cleanup**: MQTT client automatically disconnects after success or failure

**Error Responses:**
- **400**: Missing request body, username/password mismatch, or credentials below minimum length
- **403**: Business administrator attempting to test connection
- **500**: Internal processing errors or unexpected connection failures`,
    })
    @tags("APIs")
    async testMqtt(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttTestRequest",
                        type: "object",
                        additionalProperties: false,
                        required: ["brokerHost", "brokerTLSPort", "topicPrefix"],
                        properties: {
                            ...Util._objectWithoutProperties(mqttProperty, ['mqttId', 'createdAt', 'updatedAt', 'orgId', 'enabled']),
                        }
                    },
                },
            },
        })
        data: Omit<Mqtt, "orgId">

    ): Promise<any | null> {
        try {
            this.info(`testMqtt: Request Body: ${JSON.stringify(data)}`);
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('testMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            try {

                const options: any = {
                    port: data.brokerTLSPort,
                    host: data.brokerHost,
                    clientId: 'mqttjs_' + Math.random().toString(16).substr(2, 8),
                    protocol: 'ssl'
                };

                if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                    this.error(`testMqtt: Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRE_NAME_PASSWORD,
                        ErrorCode.REQUIRE_NAME_PASSWORD,
                    )
                }

                if ((data.userName?.length < userNameMinLength) || (data.password?.length < passwordMinLength)) {
                    this.error(`testMqtt: Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INCORRECT_MIN_LENGTH,
                        ErrorCode.INCORRECT_MIN_LENGTH,
                    )
                }

                if (data.userName) { options['username'] = data.userName; }
                if (data.password) { options['password'] = data.password; }

                const res = await this.testMqttConnection(options, data.topicPrefix);
                return res;
            } catch (e) {
                throw e;
            }


        } catch (error: any) {
            this.error(`testMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/mqtt', {
        responses: {
            '200': {
                description: 'MQTT configuration retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Mqtt',
                            description: 'MQTT configuration details for organization',
                            type: 'object',
                            nullable: true,
                            properties: mqttProperty
                        },
                    },
                }
            }
        },
        summary: "Retrieve MQTT configuration for organization",
        description: `Fetches the MQTT broker configuration for the specified organization. Automatically resolves to the MSP-level configuration. Returns \`null\` for MSP, Business, or Virtual Warehouse organizations that have no configuration.

**Purpose:**
Allows administrators and integrators to retrieve the current MQTT configuration for an organization, including decrypted credentials for display or verification purposes.

**Key Validations:**
- Business administrators cannot access MQTT configurations
- Organization must exist and be active in the system
- Parent organization validation performed via \`verifyParent\`
- Returns \`null\` instead of 404 for MSP, Business, or Virtual Warehouse org types without configuration

**Query Parameters:**
- \`orgId\` (integer, required): Organization ID to retrieve MQTT configuration for (must be >= 1)

**Response:**
Returns the MQTT configuration object or \`null\` if not configured:


**Behavior:**
- **MSP Resolution**: Automatically looks up configuration using the organization's \`mspId\`, not the provided \`orgId\`
- **Password Decryption**: Passwords stored with AES-256-CBC encryption are decrypted for response display
- **Graceful Not Found**: Returns \`null\` instead of 404 error for MSP, Business, or Virtual Warehouse organization types
- **Hierarchy Scoping**: Configuration is retrieved at MSP level and applies to all child organizations
- **404 vs Null**: Returns 404 for other organization types without configuration, but \`null\` for MSP/Business/VWH types

**Organization Type Handling:**
- **MSP** (\`orgTypeId: 2\`): Returns \`null\` if no configuration exists
- **Business** (\`orgTypeId: 3\`): Returns \`null\` if no configuration exists
- **Virtual Warehouse** (\`orgTypeId: 4\`): Returns \`null\` if no configuration exists
- **Other Types**: Returns 404 error if no configuration exists

**Error Responses:**
- **403**: Business administrator attempting to access configuration
- **404**: Organization not found/inactive, or MQTT configuration not found for non-MSP/Business/VWH organizations
- **500**: Database query errors, decryption failures, or internal processing errors`,
    })
    @tags("APIs")
    async getMqtt(
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number
    ): Promise<any | null> {
        try {

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgId', 'orgTypeId', 'mspId'] });
            if (!orgRes) {
                this.error(`getMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            const res: any = await this.mqttRepository.findOne({ where: { orgId: orgRes?.mspId } });
            if (!res) {
                if([CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgRes?.orgTypeId!)){
                    return null;
                }
                this.error(`getMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.MQTT_NOT_FOUND, ErrorCode.MQTT_NOT_FOUND);
                return;
            }

            var result = res;
            if (result.password != null && result.password?.length > 0) {
                result.password = this.decrypt(result.password);
            }
            return result;

        } catch (error: any) {
            this.error(`getMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/organization/{id}/mqtt/trend', {
        responses: {
            '200': {
                description: 'MQTT activity trend retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'MqttTrend',
                            description: 'Time-series MQTT activity data',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    ...mqtttrendProperty
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Retrieve MQTT message success/failure trend data",
        description: `Returns time-series metrics for MQTT message publishing activity, showing success or failure counts over the specified date range. Data can be aggregated by hour (single day) or by day (multi-day range) and includes all child organizations.

**Purpose:**
Provides visualization data for monitoring MQTT integration health and message delivery performance. Used for dashboards, reports, and troubleshooting message publishing issues.

**Key Validations:**
- Business administrators cannot access MQTT trends
- Organization must exist and be active in the system
- Parent organization validation performed via \`verifyParent\`
- \`startDate\` and \`endDate\` are processed with timezone offset and validated
- Returns empty array \`[]\` if organization has no children or invalid \`trendType\`

**Path Parameters:**
- \`id\` (integer, required): Organization ID to retrieve trend data for (must be >= 1)

**Query Parameters:**
- \`startDate\` (string, required): Start date in format \`YYYY-MM-DD\` for the trend period
- \`endDate\` (string, required): End date in format \`YYYY-MM-DD\` for the trend period
- \`timezoneOffset\` (string, required): Timezone offset in minutes (e.g., \`-300\` for EST, \`330\` for IST)
- \`children\` (boolean, optional): Always set to \`true\` internally (child organizations always included)
- \`trendType\` (string, optional): Metric type - \`'success'\` or \`'failure'\` (default: \`'success'\`, case-insensitive)

**Auto-populated Fields:**
- \`children\`: Automatically set to \`true\` regardless of query parameter value
- \`trendType\`: Normalized to lowercase and trimmed

**Response:**
Returns an array of trend data points with structure varying by date range:


**Behavior:**
- **Automatic Frequency**: Single day queries return 30-minute intervals; multi-day queries return daily aggregates
- **Child Inclusion**: Always includes all child organizations under the specified organization or its MSP
- **MSP Scoping**: If querying non-MSP organization, uses MSP's children for data aggregation
- **Empty Results**: Returns \`[]\` for organizations with no children or invalid \`trendType\`
- **Timezone Handling**: Applies \`timezoneOffset\` to align data with user's local time
- **Label Formatting**: Single-day labels show \`HH:MM\` (with 30-minute intervals); multi-day labels show \`YYYY-MM-DD\`
- **Zero Padding**: Missing data points show \`0\` for the metric (not \`null\`)

**Trend Types:**
- \`success\`: Counts of successfully published MQTT messages
- \`failure\`: Counts of failed MQTT message publishing attempts
- Other values: Returns empty array \`[]\`

**Date Range Handling:**
- **Single Day**: \`startDate == endDate\` → Hourly breakdown with 30-minute intervals
- **Multi-Day**: \`startDate < endDate\` → Daily aggregation
- Dates are processed with \`timezoneOffset\` for accurate local time alignment

**Error Responses:**
- **403**: Business administrator attempting to access trends
- **404**: Organization not found or inactive
- **500**: Database query errors, date parsing failures, or internal processing errors`,
    })
    @tags("APIs")
    async getMqttTrend(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'startDate',
            in: 'query',
            required: true,
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            required: true,
            description: 'End date for data',
            schema: { type: 'string', format: 'date' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            required: true,
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean', default: true }
        })
        children: boolean,
        @param({
            name: 'trendType',
            in: 'query',
            description: 'Trend type success or failure',
            schema: { type: 'string', default: 'success' }
        })
        trendType: string,
    ): Promise<any | null> {
        try {
            trendType = trendType ? trendType.toLowerCase().trim() : 'success';
            let diffDays;
            let responseObj;
            children = true;
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getMqttTrend: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(id);

            let frequency = diffDays == 0 ? `${freqOneDay}` : `${freqMultiDay}`;

            var orgArray = [] as any;
            if (orgRes?.mspId != undefined && id != orgRes?.mspId) {
               const childrenRes = await this.DataSource.execute(`select children from "Organization" where is_active = true and org_id = ${orgRes?.mspId}`)
               orgArray = childrenRes[0]?.children;
            } else {
               orgArray = orgRes?.children; 
            }

            if (orgArray?.length == 0) {
                return [];
            }

            const countFieldList: string[] = [];
            const returnFieldList: string[] = [];
            const resReturnList: string[] = [];
            if (trendType == 'success') {
                countFieldList.push(`sum(success)::integer as success`)
                resReturnList.push(`coalesce(res.success::integer,0) as success`)
                if (diffDays == 0) {
                    returnFieldList.push(`coalesce(sum(success)::integer,0) as success`)
                } else {
                    returnFieldList.push(`coalesce(mqtt.success,0) as success`)
                }

            } else if (trendType == 'failure') {
                countFieldList.push(`sum(failure)::integer as failure`)
                resReturnList.push(`coalesce(res.failure::integer,0) as failure`)
                if (diffDays == 0) {
                    returnFieldList.push(`coalesce(sum(failure)::integer,0) as failure`)
                } else {
                    returnFieldList.push(`coalesce(mqtt.failure,0) as failure`)
                }
            } else {
                return [];
            }
            if (diffDays == 0) {
                resReturnList.push(`interval as label`);
            }
                
            let graphDataQuery = this.orgGraphQuery.getMqttTrendForOrg({frequency, returnFieldList, orgArray, startDate, endDate, timezoneOffset, countFieldList, resReturnList, diffDays })

            //console.log(graphDataQuery);
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)
            responseObj = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
            return responseObj;

        } catch (error: any) {
            this.error(`getMqttTrend: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    async testMqttConnection(options: any, topic: string) {
        return new Promise((resolve) => {
            const client = mqtt.connect(options);

            const connectionPromise = new Promise((resolveConnection) => {
                client.on('connect', () => {
                    this.info(`testMqtt: Connected to MQTT broker: ${options?.host}`);

                    client.publish(topic, 'This is a test message', (err: any) => {
                        if (err) {
                            this.error(`testMqtt: Error publishing message: ${JSON.stringify(err)}`);
                            client.end();
                            resolve({ data: null, error: { message: err.message, code: err.code } });
                        } else {
                            this.info(`testMqtt: Message published successfully on topic: ${topic}`);
                            client.end();
                            resolve({ data: 'Message published successfully', error: null });
                        }
                    });
                });

                client.on('error', (err: any) => {
                    this.error(`testMqtt: Connection error: ${JSON.stringify(err)}`);
                    client.end();
                    resolve({ data: null, error: { message: err.message, code: err.code } });
                });
            });

            // Promise for handling the api gateway timeout of 29 seconds
            const timeoutPromise = new Promise((_, rejectTimeout) => {
                setTimeout(() => {
                    this.error('testMqtt: Connection timeout');
                    client.end();
                    rejectTimeout(new Error('Connection timed out'));
                }, 28000);
            });

            Promise.race([connectionPromise, timeoutPromise])
                .then((result) => resolve(result))
                .catch((error) => resolve({ data: null, error: { message: error.message, code: 'TIMEOUT' } }));

        });
    }

    encrypt(password: any) {
        let cipher = crypto.createCipheriv(algorithm, key, iv);
        let encrypted = cipher.update(password);
        encrypted = Buffer.concat([encrypted, cipher.final()]);
        return { iv: iv.toString('hex'), encryptedData: encrypted.toString('hex') };
    }

    decrypt(text: any) {
        let encryptedText = Buffer.from(text, 'hex');
        let decipher = crypto.createDecipheriv(algorithm, key, iv);
        let decrypted = decipher.update(encryptedText);
        decrypted = Buffer.concat([decrypted, decipher.final()]);
        return decrypted.toString();
    }
}
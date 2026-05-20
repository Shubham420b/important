import {AuthenticationBindings} from '@loopback/authentication';
import {injectable, BindingScope, inject} from '@loopback/core';
import {HttpErrors} from '@loopback/rest';
import {BaseLogger} from '../logging';
import {CATEGORY_AP, CATEGORY_SWITCH, STATUS_CONNECTED, STATUS_DEMO, STATUS_PENDING, connectionEventData, disconnectionEvent, scriptBody} from '../constants/string';
import {Base64} from 'js-base64';
import {BatchFaultHandler} from './faulthandling.service';
import {InfrastructureRepository, OrganizationRepository, VenueRepository, WiredPortsRepository} from '../repositories';
import {repository} from '@loopback/repository';
import {attachAccessPointObj, CMD_STATUS, goldenConfiguration, switchGoldenConfiguration} from '../constants';
import {TopicMessages} from 'kafkajs';
import {AWSBindings, S3ClientHandler} from '../components/aws';
import {CacheBindings, OrgCache, InfraModelCache} from '../components/cache';
import {CGWBindings} from '../components/cgw/keys';
import {EntityBindings, EntityHandler} from '../components/entity';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';
import {PkiBindings, CdsService} from '../components/pki';
import {TipBindings, TipRestAPI} from '../components/tip';
import {BackProcessUtil} from '../components/util/sevices/backprocess-util.service';
import {UtilBindings} from '../components/util/keys';

import {ConfigUtil} from '../components/util/sevices/config-util.service';
import {InfraPasswordRepository} from '../repositories/infra-password.repository';
import {InfraNetworkRepository} from '../repositories/infra-network.repository';
import {InheritRepository} from '../repositories/inherit.repository';
import {vStackBindings, vStackService} from '../components';
const {PromisePool} = require("@supercharge/promise-pool");
var path = require("path");
const DIRECTORY = path.resolve(__dirname, "../../");

import { IPERF_RUNNER_SCRIPT } from '../constants/string';

@injectable({scope: BindingScope.REQUEST})
export class InfraFunctions extends BaseLogger {
    constructor(
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(PkiBindings.CDS_SERVICE) public cdsService: CdsService,
        @inject(CacheBindings.ORG_CACHE) public orgCache: OrgCache,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(vStackBindings.VSTACK_SERVICE, {optional: true}) private vStackService: vStackService,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(UtilBindings.BACKPROCESS_UTIL) private backProcessUtil: BackProcessUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({
            method: currentUser?.method || 'InfraFunctions',
            identifier: `user:${(currentUser?.headers?.user as any)?.sub || 'InfraFunctions'}`,
            url: currentUser?.url || 'URL//',
            os: Util.currentOS(currentUser?.headers),
            browser: Util.currentBrowser(currentUser?.headers)
        })
    }




    createMessage(cmd: string, data: any): any {
        let status = data?.status || data?.success || CMD_STATUS.FAILED
        let resultDefault;
        if (status == true) {
            status = CMD_STATUS.COMPLETED;
            resultDefault = {
                "error": 0,
                "resultCode": 0,
                "text": "triggered command action"
            }
        } else if (status == CMD_STATUS.FAILED) {
            resultDefault = {
                "error": 1,
                "resultCode": 1,
                "text": "failed to execute command"
            }
        }

        let message = ""
        let result = {} as any;

        let parsedPayload = data?.payload;
        if (parsedPayload && typeof parsedPayload === "string") {
            try {
                parsedPayload = JSON.parse(parsedPayload);
            } catch (e) {
                console.error("Failed to parse payload:", e);
            }
        }

        if (data?.results?.status) {
            result = data?.results?.status;
        } else if (parsedPayload?.result?.status) {
            result = parsedPayload.result.status;
        } else {
            result = resultDefault;
        }
        switch (status) {
            case CMD_STATUS.COMPLETED:
                message = "Successfully " + cmd == 'blink' ? "blink LEDs" : cmd
                break;
            case CMD_STATUS.PENDING:
                message = "Command is in pending state."
                break;
            default:
                message = "Failed to execute " + cmd + " command."
        }
        if (cmd == "blink") {
            return {message: "Successfully LEDs blinked", status, result};
        } else if (cmd == "reboot") {
            return {message: "Successfully reboot", status, result};
        } else if (cmd == "upgrade") {
            return {message: "Successfully upgrade", status, result};
        } else if (cmd == "reset") {
            return {message: "Successfully reset", status, result};
        } else if (cmd == "cable-diagnostics" || cmd == "powercycle") {
            return {message: "Command Successfully Completed", status, result};
        }
        return "";
    }

    buildIperfParams(mode: string, triggerCommand: any): any {
        const {
            protocol,
            bandwidthMbps,
            durationSec,
            parallelStreams,
            tos, port, reverseDirection, serverIp
        } = triggerCommand || {};

        const common = {
            port: port,
            duration: mode === "client" ? (durationSec || 20) : (durationSec || 30),
            interval: 1,
        };

        if (mode === "client") {
            if (!serverIp) {
                throw new Error("serverIp is required for iperf client mode");
            }

            return {
                action: "run_client",
                ...common,
                protocol: protocol.toLowerCase(),
                server_ip: serverIp,
                bandwidth: bandwidthMbps ? `${bandwidthMbps}M` : undefined,
                parallel: parallelStreams,
                reverse: reverseDirection,
                tos,
            };

        } else if (mode === "server") {
            return {
                action: "run_server",
                ...common,
            };
        } else {
            throw new Error(`Unsupported iperf3 mode: ${mode}`);
        }
    }

    buildIperf(triggerCommand: any): any {
        const { testType } = triggerCommand || {};

        if (!testType) {
            throw new Error("iperf3 testType is required");
        }

        switch (testType) {
            case "client":
            return this.buildIperfParams("client", triggerCommand);

            case "server":
            return this.buildIperfParams("server", triggerCommand);

            default:
                throw new Error(`Unsupported iperf3 testType: ${testType}`);
        }
    }

    async createTriggerBody(trigger: string, macAddress: any, infraTypeId?: number, triggerCommand?: any): Promise<any> {
        const ipAddress = triggerCommand?.ipAddress || "8.8.8.8";
        const resolveName = triggerCommand?.resolveName || false;

        if (this.CGW_ENABLED) {
            let script = "";

            if (trigger == "ping") {
                // Determine if this is an AP or Switch based on infraTypeId
                if (infraTypeId) {
                    const category = await this.infraModelCache.getCategory(infraTypeId);
                    if (category === CATEGORY_SWITCH) {
                        script = "ping " + ipAddress.trim() + " count 3";
                    } else {
                        script = "ping " + ipAddress.trim() + " -c 3";
                    }
                } else {
                    // Default to AP format if infraTypeId is not provided
                    script = "ping " + ipAddress.trim() + " -c 3";
                }
            } else if (trigger == "traceroute") {
                if (resolveName) {
                    script = "traceroute -n " + ipAddress.trim();
                } else {
                    script = "traceroute " + ipAddress.trim();
                }

            } else if (trigger == "nslookup") {
                script = "nslookup " + ipAddress.trim();
            } else if (trigger == "iperf3") {
                const params = this.buildIperf(triggerCommand);
                const paramsJson = JSON.stringify(params);
                script = IPERF_RUNNER_SCRIPT.replace(
                    "__IPERF_PARAMS__",
                    paramsJson
                );
            }

            let scrptBody: any = {
                script: Base64.encode(script),
                serial: macAddress,
                type: "shell",
                timeout: 120,
                when: 0
            }

            return scrptBody;
        } else {
            var scrptBody = JSON.parse(JSON.stringify(scriptBody));
            scrptBody.serialNumber = macAddress;
            if (trigger == "ping") {
                // Determine if this is an AP or Switch based on infraTypeId
                if (infraTypeId) {
                    const category = await this.infraModelCache.getCategory(infraTypeId);
                    if (category === CATEGORY_SWITCH) {
                        scrptBody.script = "ping " + ipAddress.trim() + " count 3";
                    } else {
                        scrptBody.script = "ping " + ipAddress.trim() + " -c 3";
                    }
                } else {
                    // Default to AP format if infraTypeId is not provided
                    scrptBody.script = "ping " + ipAddress.trim() + " -c 3";
                }
            } else if (trigger == "traceroute") {
                if (resolveName) {
                    scrptBody.script = "traceroute -n " + ipAddress.trim();
                } else {
                    scrptBody.script = "traceroute " + ipAddress.trim();
                }

            } else if (trigger == "nslookup") {
                scrptBody.script = "nslookup " + ipAddress.trim();
            } else if (trigger == "iperf3") {
                const params = this.buildIperf(triggerCommand);
                const paramsJson = JSON.stringify(params);

                scrptBody.script = IPERF_RUNNER_SCRIPT.replace(
                    "__IPERF_PARAMS__",
                    paramsJson
                );
            }
            scrptBody.script = Base64.encode(scrptBody.script);
            return scrptBody;
        }

    }

    createEndPoint(macAddress: string, cmd: string): string {
        if (cmd == "blink") {
            return `/device/${macAddress}/leds`;
        } else if (cmd == "reboot") {
            return `/device/${macAddress}/reboot`;
        } else if (cmd == "reset") {
            return `/device/${macAddress}/factory`;
        } else if (cmd == "wifi-scan") {
            return `/device/${macAddress}/wifiscan`;
        } else if (cmd == "powercycle") {
            return `/device/${macAddress}/powercycle`;
        } else if (cmd == "cable-diagnostics") {
            return `/device/${macAddress}/cable-diagnostics`
        }
        return "";
    }

    createData(macAddress: any, cmd: string, data?: any): any {
        if (this.CGW_ENABLED) {
            macAddress = macAddress.match(/.{2}/g)?.join(':');
            if (cmd == "blink") {
                return {
                    serial: macAddress,
                    when: 0,
                    pattern: "blink",
                    duration: 10,
                };
            } else if (cmd == "reboot") {
                return {serial: macAddress, when: 0};
            } else if (cmd == "reset") {
                return {
                    serial: macAddress,
                    when: 0,
                    keep_redirector: 0,
                };
            } else if (cmd == "wifi-scan") {
                return {
                    serial: macAddress,
                    override_dfs: data.override_dfs,
                    bandwidth: data.bandwidth.toString(),
                    active: true,
                    ies: data.ies,
                };
            } else if (cmd == "powercycle") {
                return {
                    serial: macAddress,
                    when: 0,
                    ports: data.powerCyclePorts
                };
            } else if (cmd == "cable-diagnostics") {
                return {
                    serial: macAddress,
                    when: 0,
                    ports: data.cablePorts
                };
            }
            return "";
        } else {
            if (cmd == "blink") {
                return {
                    serialNumber: macAddress,
                    when: 0,
                    pattern: "blink",
                    duration: 10,
                };
            } else if (cmd == "reboot") {
                return {serialNumber: macAddress, when: 0};
            } else if (cmd == "reset") {
                return {
                    serialNumber: macAddress,
                    when: 0,
                    keepRedirector: false,
                };
            } else if (cmd == "wifi-scan") {
                return {
                    serialNumber: macAddress,
                    override_dfs: data.override_dfs,
                    bandwidth: data.bandwidth.toString(),
                    activeScan: true,
                    ies: data.ies,
                };
            } else if (cmd == "powercycle") {
                return {
                    serialNumber: macAddress,
                    when: 0,
                    ports: data.powerCyclePorts
                };
            } else if (cmd == "cable-diagnostics") {
                return {
                    serialNumber: macAddress,
                    when: 0,
                    ports: data.cablePorts
                };
            }
            return "";
        }
    }



    async getDeviceConnectionStatus(macAddress: string) {
        try {

            if (this.CGW_ENABLED) {

                const status = await this.entityHandler.fetchInfraInfo({macAddress: macAddress});

                this.info(`getDeviceConnectionStatus fetchInfraInfo response: ${JSON.stringify(status)}`);

                if(status?.data && status?.data.length){

                    let data = status.data;

                    if(data[0].infras && data[0].infras.length ){
                        let connected = data[0].infras[0]["connection_state"] === 'connected';
                        return {
                            status: connected,
                            ipAddress: undefined,
                        }
                    }
                }

                return {
                    status: false,
                    ipAddress: undefined,
                }
            }


            const status = await this.tipService.deviceStatus(macAddress);
            if (status.data) {
                return {
                    status: status.data?.connected,
                    ipAddress: status.data?.ipAddress,
                }
            } else {
                this.error(
                    `getDeviceConnectionStatus ${Util.stringifyError(status.error)
                    }`
                );

                return {
                    status: false,
                    ipAddress: undefined,
                }
            }
        } catch (e) {
            return {
                status: false,
                ipAddress: undefined,
            }
        }
    }


    validateFileName(fileName: string) {
        const resolved = path.resolve(DIRECTORY, fileName);
        if (resolved.startsWith(DIRECTORY)) return resolved;
        // The resolved file is outside DIRECTORY
        throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
    }
    async createInfrastructure(infrastructure: any, options: {venue: any, infraType: any, callback?: Function, ignoreInfraUpdate?: boolean, txOptions?: {transaction: any}}) {
        const {venue, infraType, callback, ignoreInfraUpdate, txOptions} = options;
        const identId = this.currentUser?.identityId;

        try {
            let movedToOrFromVWH = false;
            if (infrastructure.movedToOrFromVWH !== undefined) {
                movedToOrFromVWH = infrastructure.movedToOrFromVWH;
                delete infrastructure.movedToOrFromVWH;
            }
            const mapping = infrastructure?.mapping;
            const isShell = infrastructure?.macAddress ? false : true;
            if (mapping) {
                delete infrastructure.mapping;
            }
            const hasMapping = mapping && typeof mapping === 'object';

            // to handle infra shells of venue duplication
            const duplicateVenue = infrastructure?.duplicationOptions;
            if (duplicateVenue) {
                delete infrastructure.duplicationOptions;
            }

            if (!infrastructure.infraCategory) {
                infrastructure.infraCategory = infraType.infraCategory;
            }

            let infraObj = JSON.parse(JSON.stringify(infrastructure));
            if (infrastructure.infraCategory == 2) {
                infraObj.configuration = JSON.parse(
                    JSON.stringify(switchGoldenConfiguration)
                );
            }

            if (infrastructure.infraCategory == 1) {
                infraObj.configuration = JSON.parse(
                    JSON.stringify(goldenConfiguration)
                );
            }
            infraObj.status = isShell ? 'shell' : ((infraObj.realInfra == true) ? STATUS_PENDING : STATUS_DEMO);

            // Guard against race condition: re-verify venue is still active within the
            // transaction before writing the infra record. Prevents infra from being
            // assigned to a venue that was concurrently deleted after the initial check.
            let venueData: any = null;
            if (infraObj?.venueId) {
                venueData = await this.venueRepository.findOne(
                    {where: {venueId: infraObj.venueId, isActive: true}},
                    txOptions
                );
                if (!venueData) {
                    this.error(`createInfrastructure: venue:${infraObj.venueId} ${ErrorMessage.VENUE_NOT_FOUND}`);
                    Util.throwCustomError(404, ErrorMessage.VENUE_NOT_FOUND, ErrorCode.VENUE_NOT_FOUND);
                }
            }

            var responseDb;
            try {
                responseDb = await this.infrastructureRepository.create(
                    infraObj, txOptions
                );
            } catch (e) {
                this.error(
                    `making entry into db : ${infrastructure?.macAddress}, Error:`, e
                );
                let err = Util.buildError(e, 'Infrastructure')
                if (err.errorCode == ErrorCode.INFRASTRUCTURE_EXISTS) {
                    Util.throwCustomError(409, err.message, err.errorCode)
                }
                throw Util.getInternalError(e)
            }

            let accessPoint: any = {...attachAccessPointObj};
            accessPoint.serialNumber = infrastructure.macAddress;
            accessPoint.name = infrastructure.infraDisplayName;
            accessPoint.venue = venue.tipVenueId ?? "";
            accessPoint.deviceType = infraType.tipDeviceType;
            accessPoint.siteId = venue.siteId;
            accessPoint.venueId = venue?.venueId;
            accessPoint.infraItemId = responseDb?.infraItemId;
            accessPoint.infraCategory = infraType?.infraCategory;



            var getCategoryInfrastructure = await this.infraModelCache.getCategory(infraType.infraTypeId);

                await this.vStackService.addInfraInVstackOrder(venue, responseDb?.infraItemId, infraType, identId, txOptions);

                let profiles: any;
                let profileDataForTelemetry: any = {};
                let toUpdateFields: any = {};

                await this.infraPasswordRepository.createAll([{
                    infraItemId: responseDb?.infraItemId,
                    passwordTypeId: 1,
                    password: this.configUtil.encryptRandomPassword(Util.getRandomString(10))
                },
                {
                    infraItemId: responseDb?.infraItemId,
                    passwordTypeId: 2,
                    password: this.configUtil.encryptRandomPassword(Util.getRandomString(10))
                }], txOptions);
                this.info(`created password for infraItemId: ${responseDb?.infraItemId}`);

                // handle infra shells of venue duplication
                if (isShell && duplicateVenue) {
                    await this.backProcessUtil.handleInfraShellDuplication(duplicateVenue, responseDb);
                }

                if (isShell && hasMapping) {
                    const clonedResult = await this.backProcessUtil.processShellInfrastructureMapping(responseDb, mapping, identId);
                    if(clonedResult?.infra){
                        responseDb = {...responseDb, ...clonedResult?.infra};
                        toUpdateFields = {...toUpdateFields, ...clonedResult?.infra};
                    }
                    if(clonedResult?.inheritData){
                        await this.inheritRepository.create(clonedResult?.inheritData, txOptions);
                        this.info(`cloned inherit for infraItemId: ${responseDb?.infraItemId}`);
                    }
                    if(clonedResult?.networkData?.length){
                        const networkParams: any[] = [];
                        const networkPlaceholders: string[] = [];
                        for(let k = 0; k < clonedResult?.networkData.length; k++){
                            const offset = k * 3;
                            networkPlaceholders.push(`($${offset + 1}, $${offset + 2}, $${offset + 3}::text[])`);
                            networkParams.push(clonedResult?.networkData[k].networkId, clonedResult?.networkData[k].infraItemId, `{${(clonedResult?.networkData[k].bands || []).join(',')}}`);
                        }
                        const infraNetworkquery = `INSERT INTO public."InfraNetwork"(
	                        network_id, infra_item_id, bands)
	                            VALUES ${networkPlaceholders.join(',')}`;
                        await this.infraNetworkRepository.execute(infraNetworkquery, networkParams, txOptions);
                        this.info(`cloned network for infraItemId: ${responseDb?.infraItemId}`);
                    }
                    if(clonedResult?.wiredPortData?.length){
                        await this.wiredPortsRepository.createAll(clonedResult?.wiredPortData, txOptions);
                        this.info(`cloned wired ports for infraItemId: ${responseDb?.infraItemId}`);
                    }
                } else {
                    await this.backProcessUtil.inheritDataCreator(responseDb, infraType.infraCategory, identId, this.toString(), txOptions);

                    await this.backProcessUtil.initializeWiredPortsForInfrastructure(responseDb, infraType.infraCategory, identId, this.toString(), txOptions);
                    this.info(`created inherit for infraItemId: ${responseDb?.infraItemId}`);

                    await this.backProcessUtil.applyDefaultNetworkMappingForInfrastructure(responseDb, infraType.infraCategory, identId, this.toString(), txOptions);
                    this.info(`applied default network mapping for infraItemId: ${responseDb?.infraItemId}`);
                }


                //Config changes
                if (!venueData) {
                    this.error(
                        `venue:${responseDb.venueId} ${ErrorMessage.VENUE_NOT_FOUND}`
                    );
                }
                if (responseDb.infraCategory == 1) {
                    profiles = await this.backProcessUtil.getInfraProfiles([responseDb], {venue: venueData, logPrefix: this.toString(), pushVenueConfig: !isShell});

                    profileDataForTelemetry = {
                        apProfileId: profiles[0].apProfileId,
                        rfProfileId: profiles[0].rfProfileId,
                        apProfile: profiles[0].apProfile,
                        rfProfile: profiles[0].rfProfile,
                    }
                    toUpdateFields = {
                        apProfileId: profiles[0].apProfileId,
                        rfProfileId: profiles[0].rfProfileId,
                    }
                } else {
                    profiles = await this.backProcessUtil.getSwitchProfiles([responseDb], {venue: venueData, logPrefix: this.toString(), pushVenueConfig: !isShell});

                    profileDataForTelemetry = {
                        switchProfileId: profiles[0].switchProfileId,
                        switchProfile: profiles[0].switchProfile,
                    }
                    toUpdateFields = {
                        switchProfileId: profiles[0].switchProfileId,
                    }
                }


                if(txOptions){
                    try{
                        await txOptions.transaction.commit();
                        this.info(`Committed transaction for infraItemId: ${responseDb?.infraItemId}, macAddress: ${responseDb?.macAddress}`);
                    }catch(e){
                        this.error(`Failed to commit transaction for infraItemId: ${responseDb?.infraItemId}, macAddress: ${responseDb?.macAddress}`, e);
                        throw e;
                    }
                }
            const orgData = await this.organizationRepository.findOne({where: {orgId: responseDb?.orgId, isActive: true}});

            // Persist profile assignment to DB BEFORE registering with CGW.
            // CGW registration triggers a CAPABILITIES callback that reads the infra from DB —
            // if switchProfileId is still 0 at that point, CAPABILITIES builds a default config
            // with all ethernet ports disabled. By awaiting the profile update first, the
            // CAPABILITIES handler will read the correct profile and build the right config.
            if (Object.keys(toUpdateFields).length > 0) {
                await this.infrastructureRepository.updateById(responseDb.infraItemId, toUpdateFields);
                this.info(`createInfrastructure: [infraId:${responseDb?.infraItemId}] profile fields persisted before CGW registration`);
            }

            let entityResponse: any = !isShell ? await this.entityHandler.createInfrastructure(accessPoint, {ignoreInfraUpdate: ignoreInfraUpdate, identityId: identId}) : {data: null, error: null};



            if (entityResponse.error) {
                this.error(`createInfrastructure: [infraId:${responseDb?.infraItemId}] CGW create failed after commit, cleaning up orphaned records`);
                try {
                    await Promise.all([
                        this.infrastructureRepository.updateById(responseDb?.infraItemId, {isActive: false, updatedAt: new Date()}),
                        this.infrastructureRepository.execute(
                            `DELETE FROM "InfraNetwork" WHERE infra_item_id = $1`, [responseDb?.infraItemId]
                        ),
                        this.infrastructureRepository.execute(
                            `DELETE FROM "Inherit" WHERE infra_item_id = $1`, [responseDb?.infraItemId]
                        ),
                        this.infrastructureRepository.execute(
                            `UPDATE "InfraPassword" SET is_active = false WHERE infra_item_id = $1 AND is_active = true`, [responseDb?.infraItemId]
                        ),
                        this.infrastructureRepository.execute(
                            `DELETE FROM "WiredPortNetworkMapping" WHERE infra_item_id = $1`, [responseDb?.infraItemId]
                        ),
                        this.infrastructureRepository.execute(
                            `DELETE FROM "WiredPorts" WHERE infra_item_id = $1`, [responseDb?.infraItemId]
                        ),
                        this.infrastructureRepository.execute(
                            `DELETE FROM "Failed Operation" WHERE infra_item_id = $1`, [responseDb?.infraItemId]
                        ),
                        this.vStackService.deleteInfraFromVstackOrder(venue, responseDb?.infraItemId, infraType, identId),
                    ]);
                    this.info(`createInfrastructure: [infraId:${responseDb?.infraItemId}] orphaned records cleaned up`);
                } catch (cleanupErr) {
                    this.error(`createInfrastructure: [infraId:${responseDb?.infraItemId}] failed to clean up orphaned records: `, cleanupErr);
                }
                throw entityResponse;
            }
                const status = !isShell ? await this.getDeviceConnectionStatus(responseDb.macAddress!) : {status: false};
                this.debug(
                    `status for ${responseDb.macAddress
                    }: ${status}`
                );
                if (status?.status) {
                    // Profile fields were already persisted before CGW registration above.
                    // Only the status update remains — fire-and-forget is fine for this.
                    this.infrastructureRepository.updateById(responseDb.infraItemId, {status: STATUS_CONNECTED});
                }

                const kafkaMessages: TopicMessages[] = [];
                if (callback instanceof Function) {
                    kafkaMessages.push(...await callback());
                }
                kafkaMessages.push({
                    topic: KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
                    messages: [{
                        key: responseDb?.macAddress ?? responseDb?.infraItemId + '',
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.CREATE_INFRASTRUCTURE,
                                data: {
                                    venueId: responseDb?.venueId,
                                    venueName: venueData?.venueName,
                                    infraItemId: responseDb?.infraItemId,
                                    macAddress: responseDb?.macAddress,
                                    serialNumber: responseDb?.serialNumber,
                                    infraDisplayName: responseDb?.infraDisplayName,
                                    infraTypeId: responseDb?.infraTypeId,
                                    orgDisplayName: orgData?.orgDisplayName,
                                    isActive: true,
                                    orgId: responseDb?.orgId,
                                    infraCategory: getCategoryInfrastructure == CATEGORY_AP ? 1 : 2,
                                    realInfra: infrastructure.realInfra,
                                    status: status?.status == true ? STATUS_CONNECTED : responseDb.status,
                                    createdAt: responseDb.createdAt,
                                    type: infraType.type,
                                    infraType: infraType.infraType,
                                    sourceId: responseDb?.sourceId,
                                    bands: infraType.bands,
                                    assetTag: responseDb?.assetTag,
                                    enabled: responseDb?.enabled,
                                    provisioned: responseDb.provisioned,
                                    mapping: mapping,
                                    movedToOrFromVWH: movedToOrFromVWH,
                                    ...profileDataForTelemetry
                                }
                            }
                        })
                    }]
                }
                )

                this.debug(`kafkaMessages: ${JSON.stringify(kafkaMessages)}`);
                if (kafkaMessages.length) {
                    await this.producer.sendBatch(
                        identId,
                        kafkaMessages
                    );
                }
                if (responseDb.infraCategory == 1) {
                    this.backProcessUtil.buildInfraConfig([responseDb], {venue: venueData, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig: !isShell, identityId: identId})
                } else {
                    this.backProcessUtil.buildSwitchConfig([responseDb], {venue: venueData, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig: !isShell, identityId: identId})
                }
                if (kafkaMessages.length > 1) {
                    await new Promise(resolve => setTimeout(resolve, 200));
                }

                //
                let finalResponse = Util._objectWithoutProperties(responseDb, ["isActive"]);
                finalResponse.redirector = entityResponse?.redirector;
                this.info(
                    `Final Response of Creating AP : ${infrastructure.macAddress} and the response is : ${JSON.stringify(finalResponse)}`
                );
                return finalResponse;


        } catch (e) {
            throw e
        }
    }


}

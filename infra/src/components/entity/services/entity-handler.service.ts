import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {EntityBindings} from "../keys";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings} from "../../cgw";
import {TipBindings, TipRestAPI} from "../../tip";
import {CommandRequestPayload, EntityRequestOptions, EntityRequestPayload, EntityResponsePayload, InfrastructureRequestPayload, InfrastructureResponsePayload, ScriptRequestPayload} from "../types";
import {commandMapping} from '../../../constants/string';
import {CommandHistoryService} from '../../../services/command-history.service';
import {CacheBindings} from '../../cache/keys';
import {InfraModelCache} from '../../cache';

import {FQDNResolver, MSPFQDNBindings} from "../../msp-fqdn";

import PromisePool from '@supercharge/promise-pool';
import {attachAccessPointObj, ERROR_DISCONNECTED_DEVICE} from '../../../constants';
import { APIClient, APIClientBindings} from '../../api-client';
const crypto = require('crypto');



@injectable({tags: {[ContextTags.KEY]: EntityBindings.ENTITY_HANDLER}, scope: BindingScope.SINGLETON})
export class EntityHandler extends BaseLogger {

    configId: number = 0;

    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject("services.command-history") private commandHistoryService: CommandHistoryService,
        @inject(MSPFQDNBindings.FQDN_RESOLVER) private fqdnResolver: FQDNResolver,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,

    ) {
        super({method: 'entity', identifier: 'entity-handler'})
    }

    private infraCreate(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                let request: any = {
                    infra_group_id: payload.siteId,
                    infra_group_infras: [payload.serialNumber.match(/.{2}/g)?.join(':')],
                    "cloud-header":{
                        "shasta-infra": payload.infraItemId,
                        "shasta-infra-category": payload.infraCategory,
                        "shasta-venue": payload.venueId
                    }
                }
                const res = await this.cgwAPI.createInfras(request, options)

                if (res.success) {
                    return resolve({data: {id: res?.infra_group_id, message: "Infrastructure created successfully"}, error: null})
                } else if (res.error || res.error_message) {
                    const _err = res.error || res.error_message
                    const err = typeof _err === 'string' ? {message: _err} : _err;
                    return resolve({data: null, error: err})
                } else {
                    return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    setCloudHeader(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {

                if (this.CGW_ENABLED) {
                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infras: [payload.serialNumber.match(/.{2}/g)?.join(':')],
                        "cloud-header":{
                                "shasta-infra": payload.infraItemId,
                                "shasta-infra-category": payload.infraCategory,
                                "shasta-venue": payload.venueId
                            }
                    }
                    const res = await this.cgwAPI.setInfraCloudHeader(request, options)

                    if (res.success) {
                        return resolve({data: {id: res?.infra_group_id, message: "Infrastructure header set successfully"}, error: null})
                    } else if (res.error || res.error_message) {

                        let cloudHeaderRes:any = await this.cgwAPI.setInfraCloudHeader(request, options)

                        if(cloudHeaderRes.success){
                            return resolve({data: {id: res?.infra_group_id, message: "Infrastructure created successfully"}, error: null})
                        }else if (cloudHeaderRes.error || cloudHeaderRes.error_message) {
                            const _err = cloudHeaderRes.error || cloudHeaderRes.error_message
                            const err = typeof _err === 'string' ? {message: _err} : _err;
                            return resolve({data: null, error: err})
                        } else {
                            return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                        }
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                }
                else{
                    return resolve({data: {message: "Infrastructure Cloud Header Set Successfully"}, error: null})
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    private infraDelete(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                let request: any = {
                    infra_group_id: payload.siteId,
                    infra_group_infras: [payload.serialNumber.match(/.{2}/g)?.join(':')],
                    connected_infras_issue_factory: options?.factoryResetInfra || false,
                }
                const res = await this.cgwAPI.deleteInfras(request, options)
                if (res.success) {
                    return resolve({data: {id: res?.infra_group_id, message: "Infrastructure deleted successfully"}, error: null})
                } else if (res.error || res.error_message) {
                    const _err = res.error || res.error_message
                    const err = typeof _err === 'string' ? {message: _err} : _err;
                    return resolve({data: null, error: err})
                } else {
                    return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    getIdentityInfo = async (identityId: string) => {
        try {

            this.info(`getIdentityInfo: Fetching identity info for identityId: ${identityId}`);

            const res = await this.apiClient.interMicroServiceCall({method: 'GET', url: process.env.ORG_URL + `/identity-info?identities=${identityId}`,})

            this.info(`getIdentityInfo: Fetched res for identityId: ${identityId} res: ${JSON.stringify(res)}`);

            let requiredData = {
                email: '',
                userName: ''
            } as any;

            if (res.error) {
                throw res.error;
            }
            if (res.data && res.data[identityId]) {
                const identityInfo = res.data[identityId];
                requiredData.email = identityInfo.email;
                requiredData.userName = identityInfo.userName;
            } else {
                requiredData.email = identityId;
                requiredData.userName = identityId;
            }

            return requiredData;

        } catch (e) {

            throw e;
        }
    }

    parseResult(res: any, cmd: string): Promise<any> {
        return new Promise<any>(async (resolve, reject) => {
            try {
                this.debug(` ${cmd} Parse response: ${JSON.stringify(res)}`);

                let result: any = {};
                let error:any = {};

                if(res["payload"]){
                    result = typeof res["payload"] === 'object' ? res["payload"] : JSON.parse(res["payload"]);

                    if(result?.result && result?.result?.status){
                        error = result?.result?.status;
                    }
                }

                if(Object.keys(error).length === 0 && res["error_message"]){
                    error = {
                        "text": res["error_message"],
                        "error": 0
                    }
                }

                this.info(`${cmd} Parsed Result: ${JSON.stringify(result)}, Error: ${JSON.stringify(error)}`);

                return resolve({data: {result:result, error:error}, error: error});


            } catch (err) {
                this.error(`parseResult: Error in parsing result for cmd ${cmd}: `, err);
                resolve({data: null, error: err})
            }
        })
    }


    /**
     * Deletes a venue based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it calls the `deleteVenue` method of the `cgwAPI` with the `infra_group_id` from the payload and options.
     * If `CGW_ENABLED` is false, it calls the `deleteVenue` method of the `tipRestAPI` with the `id` from the payload.
     *
     * @param payload - The payload containing the venue ID to be deleted.
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the deleted venue ID and a success message if the deletion is successful,
     * or an error object if the deletion fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    deleteVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    if (payload?.venueType && payload?.venueType != 1) {
                        return resolve({data: {id: (payload?.siteId || payload?.id) as number}, error: null})
                    }
                    const res = await this.cgwAPI.deleteVenue({infra_group_id: payload.id as number}, options)
                    if (res.success) {
                        return resolve({data: {id: res?.infra_group_id, message: "Venue deleted successfully"}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    return resolve(this.tipRestAPI.deleteVenue(payload.id as string))
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    executeTrigger(payload: ScriptRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {

                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                        msg: {
                            "id": this.configId,
                            "jsonrpc": "2.0",
                            "method": "script",
                            "params": payload.script
                        },
                    }

                    let commandHistoryPayload = payload as any;
                    const res = await this.cgwAPI.commandExecute(request, options)
                    this.info(`executeTrigger: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);
                    commandHistoryPayload.status = res.success ? "COMPLETED" : "FAILED";

                    let result = await this.parseResult(res, "SCRIPT");

                    commandHistoryPayload.result = result.data.result;
                    commandHistoryPayload.statusDetails = result.data.error;
                    commandHistoryPayload.command = "SCRIPT";
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;
                    commandHistoryPayload.completedAt = new Date().toISOString();

                    let commandHistoryRes = await this.commandHistoryService.updateRecordCommand(options?.commandHistoryId!,commandHistoryPayload);

                    if(commandHistoryRes.error){
                        this.error(`executeTrigger: Error in recording command history for [macAddress:${payload.macAddress}]`, commandHistoryRes.error);
                        return resolve({data: null, error: commandHistoryRes.error});
                    }

                    if (res.success) {
                        return resolve({ commandHistoryId: commandHistoryRes?.data?.id, data: {id: res?.infra_group_id, message: "Command Executed successfully", ...res}, error: null})
                    } else if (result?.data) {
                        // Script executed but returned an error (error > 0) - pass through the actual AP result
                        return resolve({ commandHistoryId: commandHistoryRes?.data?.id, data: {id: res?.infra_group_id, ...res}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: CGW_ERROR_MESSAGE, statusCode: 400} : _err;
                        return resolve({ commandHistoryId: commandHistoryRes?.data?.id, data: null, error: err})
                    } else {
                        return resolve({ commandHistoryId: commandHistoryRes?.data?.id, data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }

                } else {

                    let scriptResponse = await this.tipRestAPI.runScript(
                        payload?.macAddress,
                        payload?.script
                    );

                    this.debug(`Script response: ${JSON.stringify(scriptResponse)}`);

                    if (scriptResponse.error) {
                        this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                        let cerr = Util.getTipGTWError(scriptResponse.error);
                        return resolve({data: null, error: cerr});
                    }

                    if (scriptResponse?.data?.results) {
                        return resolve({data: scriptResponse.data.results, error: null});
                    } else {
                        if (scriptResponse.error) {
                            this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                            return resolve({data: null, error: Util.getTipGTWError(scriptResponse.error)});
                        } else {
                            return resolve({
                                data: scriptResponse.data ||
                                    "Traceroute command failed to reach the target server. Please try again after sometime.", error: null
                            });
                        }
                    }

                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    execute(payload: CommandRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {

                    this.configId = this.configId + 1;

                    if(payload.command == "reset"){
                        payload.command = "factory";
                    }else if(payload.command == "blink"){
                        payload.command = "leds";
                    }else if(payload.command == "wifi-scan"){
                        payload.command = "wifiscan";
                    }

                    let commandHistoryCommand = commandMapping[payload.command] || payload.command;

                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                        msg: {
                            "id": this.configId,
                            "jsonrpc": "2.0",
                            "method": payload.command,
                            "params": payload.data
                        },
                    }

                    let commandHistoryPayload = payload as any;
                    const res = await this.cgwAPI.commandExecute(request, options)
                    this.info(`execute: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);
                    commandHistoryPayload.status = res.success ? "COMPLETED" : "FAILED";

                    let result = await this.parseResult(res, payload.command);

                    commandHistoryPayload.result = result.data.result;
                    commandHistoryPayload.statusDetails = result.data.error;
                    commandHistoryPayload.command = commandHistoryCommand;
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;

                    await this.commandHistoryService.recordCommand(commandHistoryPayload);

                    if (res.success) {
                        return resolve({data: {id: res?.infra_group_id, message: "Command Executed successfully", ...res}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err, statusCode: 400} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }

                } else {

                    const commandStatus = await this.tipRestAPI.cmdExecute(payload.endpoint, payload.data);

                    if(commandStatus.error){
                        return resolve({data:null, error:commandStatus.error});
                    }

                    return resolve({data: commandStatus.data, error:null});
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    createInfrastructure(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    resolve(this.infraCreate(payload));
                } else {
                    try {

                        delete payload.siteId;
                        const ignoreInfraUpdate = options?.ignoreInfraUpdate;
                        //Update at both
                        var parallelTaskTip: any = await Promise.all([
                            !ignoreInfraUpdate ? this.tipRestAPI.updateAccessPoint(payload) : Promise.resolve({data: null, error: {code: 400, statusCode: 404, message: "Infra does not exist"}}),
                            !ignoreInfraUpdate ? this.tipRestAPI.updateAccessPointGateway(payload) : Promise.resolve({data: null, error: {code: 400, statusCode: 404, message: "Infra does not exist"}})
                        ])

                        let responseAP: any = parallelTaskTip[0]
                        let responseAPGateway: any = parallelTaskTip[1]

                        if (responseAP.error && responseAPGateway.error) {
                            if(!ignoreInfraUpdate){
                                this.error(`Updating on TIP Provision for Serial Number : ${payload?.serialNumber}, data: ${JSON.stringify(payload)} and the error is :`,responseAP.error);
                                this.error(`Updating on TIP Gateway for Serial Number : ${payload.serialNumber} and the error is :`,responseAPGateway.error);
                                let tipProError = Util.getTipError(responseAP.error)

                                if (tipProError?.code == (ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET)) {
                                    return resolve({data: null, error: responseAP.error})
                                }

                                let tipGTWError = Util.getTipGTWError(responseAPGateway.error)

                                if (tipGTWError?.code == (ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET)) {
                                    return resolve({data: null, error: responseAPGateway.error})
                                }
                            }


                            parallelTaskTip = await Promise.all([
                                this.tipRestAPI.createAccessPoint(payload),
                                this.tipRestAPI.createAccessPointGateway(payload)
                            ])

                            responseAP = parallelTaskTip[0]
                            responseAPGateway = parallelTaskTip[1]

                        } else if (responseAP.error) {
                            this.error(`Updating on TIP Provision for Serial Number : ${payload.serialNumber}, data: ${JSON.stringify(payload)} and the error is :`,responseAP.error);
                            let tipProError = Util.getTipError(responseAP.error)
                            if (tipProError?.code == (ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET)) {

                                return resolve({data: null, error: responseAP.error})

                            }
                            responseAP = await this.tipRestAPI.createAccessPoint(payload)
                        } else if (responseAPGateway.error) {
                            this.error(`Updating on TIP Gateway for Serial Number : ${payload.serialNumber} and the error is :`,responseAPGateway.error);
                            let tipGTWError = Util.getTipGTWError(responseAPGateway.error)
                            if (tipGTWError?.code == (ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET)) {
                                return resolve({data: null, error: responseAPGateway.error})
                            }
                            responseAPGateway = await this.tipRestAPI.createAccessPointGateway(payload)
                        }


                        if (responseAP.data && responseAPGateway.data) {

                            return resolve({data: responseAP.data, error: null});

                        } else {
                            if (responseAP.error) {
                                this.error(`Creating on TIP Provision for Serial Number : ${payload.serialNumber}, data: ${JSON.stringify(payload)} and the error is :`,responseAP.error);
                                this.tipRestAPI.deleteAccessPointGateway(payload.serialNumber);
                            }
                            if (responseAPGateway.error) {
                                this.error(`Creating on TIP Gateway for Serial Number : ${payload.serialNumber} and the error is :`,responseAPGateway.error);
                                this.tipRestAPI.deleteAccessPoint(payload);
                            }
                            if (responseAP.error) {
                                throw responseAP.error
                            }
                            if (responseAPGateway.error) {
                                throw responseAPGateway.error
                            }
                        }
                    } catch (e) {
                        resolve({data: null, error: e})
                    }
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    updateInfrastructure(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {

                    if (payload.siteId !== payload.previousSiteId) {

                        let deleteResponse = await this.infraDelete({...payload, siteId: payload.previousSiteId});

                        if (deleteResponse.error) {
                            return resolve({data: null, error: deleteResponse.error});
                        }

                        let createResponse = await this.infraCreate(payload);

                        if (createResponse.error) {

                            await this.infraCreate({...payload, siteId: payload.previousSiteId});
                            return resolve({data: null, error: createResponse.error});
                        }

                    }else{

                        let cloudHeaderReq:any = {
                            siteId: payload.siteId,
                            venueId: payload.venueId,
                            serialNumber: payload.serialNumber,
                            infraCategory: payload.infraCategory,
                            infraItemId: payload.infraItemId
                        }

                        let cloudHeaderRes:any = await this.setCloudHeader(cloudHeaderReq);

                        if (cloudHeaderRes.data) {
                            return resolve({data: {id: payload.siteId, message: "Infrastructure created successfully"}, error: null})
                        }else if (cloudHeaderRes.error || cloudHeaderRes.error_message) {
                            const _err = cloudHeaderRes.error || cloudHeaderRes.error_message
                            const err = typeof _err === 'string' ? {message: _err} : _err;
                            return resolve({data: null, error: err})
                        } else {
                            return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                        }
                    }

                    return resolve({data: {id: payload.siteId, message: "Infrastructure updated successfully"}, error: null})

                } else {

                    delete payload.siteId;
                    delete payload.previousSiteId;

                    let updateResponse = await this.tipRestAPI.updateAccessPoint(
                        payload
                    );

                    this.debug(
                        `updateInfrastructure: ${payload?.serialNumber} response: ${JSON.stringify(updateResponse)}`
                    );

                    if (updateResponse.error) {
                        this.error(
                            `updateInfrastructure: Update Error: ${Util.stringifyError(
                                updateResponse.error
                            )}`
                        );
                        return resolve({data: null, error: updateResponse.error});
                    }

                    return resolve({data: updateResponse, error: null});

                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    deleteInfrastructure(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    resolve(this.infraDelete(payload, options));
                } else {

                    delete payload.siteId;

                    var delResponse = await Promise.all([
                        this.tipRestAPI.deleteAccessPoint(payload?.serialNumber),
                        this.tipRestAPI.deleteAccessPointGateway(payload?.serialNumber)
                    ])

                    this.debug(
                        `deleteInfrastructure: Provisioning deleteAccessPont ${payload?.serialNumber
                        } response: ${JSON.stringify(delResponse[0])}`
                    );

                    if (delResponse[0].error && Util.extractStatusCodeWithAnyType(delResponse[0].error) != 404) {
                        this.error(
                            `deleteInfrastructure: delete on Tip-Prov Error: `,delResponse[0].error
                        );

                        if(delResponse[1].error === null){
                            this.tipRestAPI.createAccessPointGateway(payload);
                        }

                        return resolve({data: null, error: delResponse[0].error})
                    }

                    if (
                        delResponse[1].error &&
                        Util.extractStatusCodeWithAnyType(delResponse[1].error) != 404
                    ) {
                        this.error(
                            `deleteInfrastructure: Delete on Tip-Gateway Error: `,delResponse[1].error
                        );

                        if(delResponse[0].error === null){
                            this.tipRestAPI.createAccessPoint(payload);
                        }

                        return resolve({data: null, error: delResponse[1].error})
                    }

                    if(delResponse[0].error && delResponse[1].error){
                        this.error(
                            `deleteInfrastructure: Delete on Tip-Gateway Error: `,delResponse[1].error
                        );

                        this.error(
                            `deleteInfrastructure: delete on Tip-Prov Error: `,delResponse[0].error
                        );

                        return resolve({data: null, error: delResponse[0].error})
                    }

                    return resolve({data: delResponse, error: null});
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }


    createInfraType(payload: any): Promise<any> {
        return new Promise<any>((resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    return resolve({data: {device_type: payload.tipDeviceType, message: "InfraType Created Successfully"}, error: null})
                } else {
                    resolve(this.tipRestAPI.createInfraType(payload))
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    deleteInfraType(payload: any): Promise<any> {
        return new Promise<any>((resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    return resolve({data: {device_type: payload.tipDeviceType, message: "InfraType Deleted Successfully"}, error: null})
                } else {
                    resolve(this.tipRestAPI.deleteInfraType(payload));
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    getLastState(payload: any, options?: EntityRequestOptions): Promise<any> {
        return new Promise<any>(async (resolve, reject) => {
            try {
                if(!this.CGW_ENABLED){
                    return resolve({data: null, error: {message: "No state is not available"}})
                }
                let request: any = {
                    infra_group_id: payload.siteId,
                    infra_group_infra: payload.serialNumber.match(/.{2}/g)?.join(':'),
                }
                const res = await this.cgwAPI.getLastState(request, options)

                if (res.success) {
                    return resolve({data: {payload: res?.payload, timestamp: res?.timestamp, message: "Last state message fetched successfully"}, error: null})
                } else if (res.error || res.error_message) {
                    const _err = res.error || res.error_message
                    const err = typeof _err === 'string' ? {message: _err} : _err;
                    return resolve({data: null, error: err})
                } else {
                    return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    fetchInfraInfo(payload?: any, options?: EntityRequestOptions): Promise<any> {
        return new Promise<any>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    let requestPayload: any = {
                        infra_macs: [payload.macAddress.match(/.{2}/g)?.join(':')],
                    }

                    const res = await this.cgwAPI.fetchInfraInfo(requestPayload, {...options, requestTimeoutMS: 120000})
                    if(!res.success){
                        this.info(`fetchInfraInfo: ${JSON.stringify(res)}`)
                    }
                    if (res.success) {
                        return resolve({data: res?.groups || [], error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    resolve({data: {}, error: null})
                }
            } catch (err) {
                this.error(`Error: `,err);
                resolve({data: null, error: err})
            }
        })
    }


    fetchInfras(payload?: any, options?: EntityRequestOptions): Promise<any> {
        return new Promise<any>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    let requestPayload: any = {}
                    if(payload){
                        requestPayload = payload
                    }else{
                        requestPayload = {infra_group_id: 0}
                    }
                    const res = await this.cgwAPI.fetchInfras(requestPayload, {...options, requestTimeoutMS: 120000})
                    if(!res.success){
                        this.info(`fetchInfras: ${JSON.stringify(res)}`)
                    }
                    if (res.success) {
                        return resolve({data: res?.groups || [], error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    resolve({data: [], error: null})
                }
            } catch (err) {
                this.error(`Error: `,err);
                resolve({data: null, error: err})
            }
        })
    }
    fetchGroups(payload?: any, options?: EntityRequestOptions): Promise<any> {
        return new Promise<any>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    let requestPayload: any = {}
                    if(payload){
                        requestPayload = payload
                    }else{
                        requestPayload = {infra_group_id: 0}
                    }
                    const res = await this.cgwAPI.fetchGroups(requestPayload, {...options, requestTimeoutMS: 120000})
                    if(!res.success){
                        this.info(`fetchGroups: ${JSON.stringify(res)}`)
                    }
                    if (res.success) {
                        return resolve({data: res?.groups || [], error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    resolve({data: {}, error: null})
                }
            } catch (err) {
                this.error(`Error: `,err);
                resolve({data: null, error: err})
            }
        })
    }
    createVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    if(payload?.venueType && payload?.venueType != 1){
                        return resolve({data: {id: (payload?.siteId || payload?.id) as number}, error: null})
                    }
                    const res = await this.cgwAPI.createVenue({infra_group_id: payload.id as number, "cloud-header":{
                            "shasta-org": payload.orgId,
                            "shasta-site-venue": payload.id as number
                        }}, options)
                    if(res.success){
                        // const cloudHeaderRes = await this.setCloudHeader({siteId: payload.id as number, orgId: payload.orgId}, options)
                        // if(cloudHeaderRes.error){
                        //     this.error(`Error setting cloud header [siteId:${payload?.id}]:`,cloudHeaderRes.error)
                        // }
                        return resolve({data: {id: res.infra_group_id}, error: null})
                    }else if(res.error || res.error_message){
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                }else{
                    return resolve(this.tipRestAPI.createVenue({name: payload.name, entity: payload.parent}))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    setSiteCloudHeader(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                    let request: any = {
                        infra_group_id: payload.siteId,
                        "cloud-header":{
                            "shasta-org": payload.orgId,
                            "shasta-site-venue": payload.siteId
                        }
                    }
                    const res = await this.cgwAPI.setInfraGroupCloudHeader(request, options)

                    if (res.success) {
                        return resolve({data: {id: res?.infra_group_id, message: "Infra Group header set successfully"}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }


            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }
    /**
     * Creates a new entity based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it resolves with a predefined entity ID.
     * If `CGW_ENABLED` is false, it calls the `createEntity` method of the `tipRestAPI` with the `name` and `entity` from the payload.
     *
     * @param payload - The payload containing the necessary information to create a new entity.
     * @param payload.name - The name of the entity to be created (only applicable when `CGW_ENABLED` is false).
     * @param payload.parent - The ID of the parent entity (only applicable when `CGW_ENABLED` is false).
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the created entity ID if the creation is successful,
     * or an error object if the creation fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    createEntity(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {id: 'tip-entity-id'}, error: null})
                }else{
                    //return resolve({data: {id: 'eeeeeeee-f2e6-46ca-a04a-35d3d873712d', name: payload.name}, error: null})
                    return resolve(this.tipRestAPI.createEntity({name: payload.name, parent: payload.parent}))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    /**
     * Deletes an entity based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it resolves with a predefined entity ID.
     * If `CGW_ENABLED` is false, it calls the `deleteEntity` method of the `tipRestAPI` with the `id` from the payload.
     *
     * @param payload - The payload containing the necessary information to delete an entity.
     * @param payload.id - The ID of the entity to be deleted (required).
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the deleted entity ID and a success message if the deletion is successful,
     * or an error object if the deletion fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    deleteEntity(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {id: 'tip-entity-id'}, error: null})
                }else{
                    //return resolve({data: {id: payload.id as string}, error: null})
                    return resolve(this.tipRestAPI.deleteEntity(payload.id as string))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    /**
     * Updates an entity based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it resolves with a predefined entity ID and updated name.
     * If `CGW_ENABLED` is false, it calls the `updateEntity` method of the `tipRestAPI` with the `id` and `name` from the payload.
     *
     * @param payload - The payload containing the necessary information to update an entity.
     * @param payload.id - The ID of the entity to be updated (required).
     * @param payload.name - The new name of the entity to be updated (required).
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the updated entity ID and name if the update is successful,
     * or an error object if the update fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    updateEntity(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {...payload} as any, error: null})
                }else{
                    //return resolve({data: {id: payload.id as string, name: payload.name}, error: null})
                    return resolve(this.tipRestAPI.updateEntity(payload.id as string, {name: payload.name}))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    updateVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {id: payload.id as number, name: payload.name}, error: null})
                }else{
                    const reqpayload:any = {};
                    if(payload.name) reqpayload['name'] = payload.name;
                    if(payload.entity) reqpayload['entity'] = payload.entity;
                    return resolve(this.tipRestAPI.updateVenue(payload.id as string, reqpayload))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    /**
     * Retrieves an entity based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it resolves with a predefined entity ID.
     * If `CGW_ENABLED` is false, it calls the `getEntity` method of the `tipRestAPI` with the `id` from the payload.
     *
     * @param payload - The payload containing the necessary information to retrieve an entity.
     * @param payload.id - The ID of the entity to be retrieved (required).
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the retrieved entity data if the retrieval is successful,
     * or an error object if the retrieval fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    getEntity(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {...payload} as any, error: null})
                }else{
                    //return resolve({data: {id: 'tip-entity-id'}, error: null})
                    return resolve(this.tipRestAPI.getEntity(payload.id as string))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })

    }
    getVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {id: payload.id as number}, error: null})
                }else{
                    return resolve(this.tipRestAPI.getVenue(payload.id as string))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }
    getInventory(): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {taglist: []} as any, error: null})
                }else{
                    return resolve(this.tipRestAPI.getInventory())
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }

    executeRTTY(payload: CommandRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    this.configId = this.configId + 1;

                    let data:any = {
                        id: crypto.randomBytes(16).toString('hex'),
                        method: "rtty",
                        token: process.env.RTTY_TOKEN,
                        server: this.fqdnResolver.resolveUrl('RTTY_URL',payload.topMspId),
                        port: parseInt(this.fqdnResolver.resolveUrl('RTTY_PORT',payload.topMspId)),
                        serial: payload.macAddress,
                        password: "",
                        user: payload.identityId,
                        timeout: 60
                    }

                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                        msg: {
                            "id": this.configId,
                            "jsonrpc": "2.0",
                            "method": "rtty",
                            "params": data
                        },
                    }

                    let commandHistoryPayload = payload as any;
                    const res = await this.cgwAPI.commandExecute(request, options)
                    this.info(`executeRTTY: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);
                    commandHistoryPayload.status = res.success ? "COMPLETED" : "FAILED";
                    let result = await this.parseResult(res, "RTTY");

                    commandHistoryPayload.result = result.data.result;
                    commandHistoryPayload.statusDetails = result.data.error;
                    commandHistoryPayload.command = "RTTY";
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;

                    await this.commandHistoryService.recordCommand(commandHistoryPayload);

                    if (res.success) {
                        return resolve({
                            data: {
                                id: res?.infra_group_id,
                                message: "RTTY session initiated successfully",
                                ...res,
                                connectionId: data.id,
                                server: data.server,
                            },
                            error: null
                        })
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err, statusCode: 400} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    const rttyResponse = await Promise.all([
                        this.tipRestAPI.getAnAccessPointGateway(payload.macAddress),
                        this.tipRestAPI.runRTTY(payload.macAddress, payload.topMspId)
                    ]);

                    let response = {
                        ...rttyResponse[1].data
                    };
                    response["server"] = this.fqdnResolver.resolveUrl('RTTY_URL',payload.topMspId);

                    if (rttyResponse[0].data) {
                        response["devicePassword"] = rttyResponse[0].data["devicePassword"];
                    }

                    return resolve({data: response, error: null});
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

    createConfiguration(payload: InfrastructureRequestPayload, options?: EntityRequestOptions): Promise<InfrastructureResponsePayload> {
        return new Promise<InfrastructureResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    this.configId = this.configId + 1;
                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                        msg: {
                            "id": this.configId,
                            "jsonrpc": "2.0",
                            "method": "configure",
                            "params": {
                                "update_pending": payload?.updatePending || false,
                                "config": payload.configuration,
                                "serial": payload.macAddress,
                                "uuid": payload.configuration.uuid,
                                "when": 0
                            },
                        },
                    }
                    let commandHistoryPayload = payload as any;
                    commandHistoryPayload.createdAt = new Date().toISOString();
                    const res = await this.cgwAPI.configure(request, options)
                    this.info(`createConfiguration: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);
                    commandHistoryPayload.status = res.success ? "IN_PROGRESS" : "FAILED";
                    if(res["error_message"] && (res["error_message"].includes("skipped") || (res["error_message"].includes(ERROR_DISCONNECTED_DEVICE)))){
                        commandHistoryPayload.status = "SKIPPED"
                    }
                    let result = await this.parseResult(res, "CONFIGURE");
                    let identInfo = await this.getIdentityInfo(payload.identityId ?? "");

                    commandHistoryPayload.executedAt = new Date().toISOString();
                    commandHistoryPayload.completedAt = new Date().toISOString();
                    commandHistoryPayload.result = result.data.result;
                    commandHistoryPayload.statusDetails = result.data.error;
                    commandHistoryPayload.email = identInfo?.email || "";
                    commandHistoryPayload.userName = identInfo?.userName || "";
                    commandHistoryPayload.command = "CONFIGURE";
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;
                    await this.commandHistoryService.recordCommand(commandHistoryPayload);



                    if (res.success) {
                        return resolve({data: {id: payload?.siteId, message: "configuration updated successfully"}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                } else {
                    try {

                        let configString: string = JSON.stringify(payload.configuration);
                        let config = {
                            UUID: 1,
                            serialNumber: payload.macAddress,
                            when: 0,
                            configuration: configString,
                        };

                        const res = await this.tipRestAPI.createConfiguration(config, payload.macAddress);

                        if (res.error) {
                            this.info(
                                `createConfiguration: [macAddress:${payload.macAddress}] Error : ${Util.stringifyError(
                                res.error
                                )}`
                            );

                            return resolve({data: null, error: res.error})
                        }

                        return resolve({data: res.data, error: null});

                    } catch (e) {
                        resolve({data: null, error: e})
                    }
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }
     async bulkDeleteInfras(infras: any, venues: any, logPrefix: string) {
            if (infras && infras.length > 0) {
                await PromisePool.withConcurrency(
                    Math.min(20, infras.length)
                )
                    .for(infras)
                    .process(async (infrastructure: any) => {
                        if (!infrastructure?.macAddress) {
                            this.error(`${logPrefix} infrastructure is shell device, skipping`);
                            return;
                        }
                        const infraTypeObj = await this.infraModelCache.get(infrastructure.infraTypeId)

                        const finVen = venues.find((ven: any) => ven.venueId === infrastructure.venueId);

                        let infraItemDelObj: any = {...attachAccessPointObj};
                        infraItemDelObj.serialNumber = infrastructure?.macAddress;
                        infraItemDelObj.name = infrastructure?.infraDisplayName;
                        infraItemDelObj.deviceType = infraTypeObj?.tipDeviceType;
                        infraItemDelObj.venue = finVen?.tipVenueId ? finVen.tipVenueId : "";
                        infraItemDelObj.siteId = finVen?.siteId;

                        const resInfra = await this.deleteInfrastructure(infraItemDelObj, {factoryResetInfra: true});

                        if (resInfra.error) {
                            this.error(`${logPrefix} [${infrastructure.macAddress}] error while deleting infra from sdk `, resInfra.error);
                            return;
                        }
                        this.info(`${logPrefix} [${infrastructure.macAddress}] deleted infra from sdk`);
                    });
            }
        }
    async bulkUpdateInfras(infras: any, venues: any, virtualVenue: any, logPrefix: string) {
            if (!infras || !infras.length) return;

            await PromisePool.withConcurrency(Math.min(20, infras.length))
                .for(infras)
                .process(async (infra: any) => {
                    const infraPrefix = `[infraItemId:${infra.infraItemId}]`;
                    if (!infra?.macAddress) {
                        this.error(`${logPrefix} ${infraPrefix} infrastructure is shell device, skipping`);
                        return;
                    }
                    const infraTypeObj = await this.infraModelCache.get(infra.infraTypeId);
                    const _prevVenue = venues.find((ven: any) => ven.venueId === infra.venueId);
                    let accessPointObj: any = {
                        serialNumber: infra.macAddress,
                        devClass: "any",
                        entity: "",
                        venue: virtualVenue?.tipVenueId,
                        name: infra.infraDisplayName,
                        deviceType: infraTypeObj?.tipDeviceType,
                        siteId: virtualVenue?.siteId,
                        previousSiteId: _prevVenue?.siteId,
                        venueId: virtualVenue?.venueId,
                        infraItemId: infra?.infraItemId,
                        infraCategory: infraTypeObj?.infraCategory
                    };
                    this.info(`${logPrefix} ${infraPrefix} [${infra.macAddress}] Infrastructure moving to virtual Venue ${virtualVenue?.venueId}`);
                    const resInfra = await this.updateInfrastructure(accessPointObj);
                    if (resInfra.error) {
                        this.error(`${logPrefix} ${infraPrefix} [${infra.macAddress}] error while updating infra at sdk `, resInfra.error);
                        return;
                    }
                    this.info(`${logPrefix} ${infraPrefix} [${infra.macAddress}] updated infra at sdk`);
                });
        }

}

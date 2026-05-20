import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {EntityBindings} from "../keys";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings} from "../../cgw";
import {TipBindings, TipRestAPI} from "../../tip";
import {EntityRequestOptions, EntityRequestPayload, EntityResponsePayload, InfrastructureRequestPayload, InfrastructureResponsePayload} from "../types";
import {CloudEventService} from '../../../services';



@injectable({tags: {[ContextTags.KEY]: EntityBindings.ENTITY_HANDLER}, scope: BindingScope.SINGLETON})
export class EntityHandler extends BaseLogger {

    configId: number = 0;

    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject("services.cloudevent-service") private cloudEvent: CloudEventService,

    ) {
        super({method: 'entity', identifier: 'entity-handler'})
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
                    commandHistoryPayload.status = res.success ? "IN_PROGRESS" : "FAILED";

                    commandHistoryPayload.executedAt = new Date().toISOString();
                    commandHistoryPayload.completedAt = new Date().toISOString();
                    commandHistoryPayload.result = res;
                    commandHistoryPayload.email = "";
                    commandHistoryPayload.userName = "";
                    commandHistoryPayload.commandName = "CONFIGURE";
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;

                    await this.cloudEvent.recordCommand(commandHistoryPayload, payload.identityId);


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
}

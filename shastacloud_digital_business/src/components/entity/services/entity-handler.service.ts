import {BindingScope, ContextTags, Getter, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {EntityBindings} from "../keys";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings} from "../../cgw";
import {TipBindings, TipRestAPI} from "../../tip";
import {EntityRequestOptions, EntityRequestPayload, EntityResponsePayload} from "../types";
import {TicketApiService} from '../../../services';



@injectable({tags: {[ContextTags.KEY]: EntityBindings.ENTITY_HANDLER}, scope: BindingScope.SINGLETON})
export class EntityHandler extends BaseLogger {
    commandId: number = 0;
    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject.getter('services.ticketapi') private getTicketService: Getter<TicketApiService>,
    ) {
        super({method: 'entity', identifier: 'entity-handler'})
    }

    getASB_URL(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {
                    this.commandId = this.commandId + 1;
                    let request: any = {
                        infra_group_id: payload.siteId,
                        infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                        msg: {
                            "id": this.commandId,
                            "jsonrpc": "2.0",
                            "method": "script",
                            "params": {
                                "serial": payload.macAddress,
                                "when": 0,
                                "type": "diagnostic",
                                "uri": payload.uri
                            },
                        },
                    }

                    if (payload.usePut !== undefined && payload.usePut === true) {
                        request.msg.params['method'] = 'put';
                    }

                    const res = await this.cgwAPI.sendScript(request, options);

                    const ticketapi = await this.getTicketService();
                    await ticketapi.sendToCmdHistory({command: "SCRIPT", macAddress: payload.macAddress, identId: payload.cmdHistory.identId, request: request, infraItemId: payload.cmdHistory.infraItemId, venueId: payload.cmdHistory.venueId, orgId: payload.cmdHistory.orgId, uuid: res.uuid});

                    if (res.success) {
                        return resolve({data: {downLoadURL: payload.uri, serialNumber: payload.macAddress, token: null, uuid: res.uuid}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        await ticketapi.updateCmdHistory({macAddress: payload.macAddress, identId: payload.cmdHistory.identId, result: err, infraItemId: payload.cmdHistory.infraItemId, status: "FAILED", uuid: res.uuid});
                        return resolve({data: null, error: err})
                    } else {
                        await ticketapi.updateCmdHistory({macAddress: payload.macAddress, identId: payload.cmdHistory.identId, result: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}, infraItemId: payload.cmdHistory.infraItemId, status: "FAILED", uuid: res.uuid});
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                    //return resolve({data: null, error: new Error('Unable to execute asb command')});
                } else {
                    const res = await this.tipRestAPI.getASB_URL(payload.macAddress, payload.orgId);
                    return resolve(res);
                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
    }

}

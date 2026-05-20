import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {EntityBindings} from "../keys";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings} from "../../cgw";
import {CommandRequestPayload, EntityRequestOptions, EntityResponsePayload, ScriptRequestPayload} from "../types";
import { KafkaBindings, KafkaProducerHandler } from "../../kafka";
import { commandMapping } from "../../../global";
const uuid = require("uuid");



@injectable({tags: {[ContextTags.KEY]: EntityBindings.ENTITY_HANDLER}, scope: BindingScope.SINGLETON})
export class EntityHandler extends BaseLogger {

    configId: number = 0;

    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,

    ) {
        super({method: 'entity', identifier: 'entity-handler'})
    }

    async recordCommand(data: any, identityId: string) {
        try {

        this.info(`recordCommand: user:${identityId} data: ${JSON.stringify(data)}`);

        const eventData = JSON.stringify({
            id: identityId,
            message: {
            category: KAFKA.CATEGORY.COMMAND_HISTORY,
            data: data,
            },
        })

        this.producer.send(
            KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
            identityId,
            [{value:eventData}]
        );


        } catch (err) {
        this.error(
            `recordCommand: [${identityId}] Error : ${Util.stringifyError(err)}`
        );
        }

    }

      async updateCmdHistory(payload: {macAddress: string, identityId: string, result: any, infraItemId: number, status: string, uuid: any}) {
        
        var cmdData: any = {
            "macAddress": payload.macAddress,
            "status": payload.status,
            "result": payload.result,
            "uuid": payload.uuid,
            "completedAt": new Date().toISOString(),
            "infraItemId": payload.infraItemId
        }

        this.producer.send(
            KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
            payload.identityId,
            [{
                value: JSON.stringify({
                    id: payload.identityId,
                    message: {
                        category: KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY,
                        data: cmdData
                    }
                })
            }]
        );
    }

    private resolveCommandName(payload: CommandRequestPayload): string {
        if (payload.command === 'rrm') return commandMapping.CLIENT_DISCONNECT;
        return payload.command;
    }

    async executeTrigger(payload: CommandRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        let requestUuid: string = '';
        try {
            if (!this.CGW_ENABLED) {
                this.error(`executeTrigger: CGW is disabled. Cannot execute command ${payload.command} for macAddress: ${payload.macAddress}`);
                throw {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED};
            }

            this.configId = this.configId + 1;
            requestUuid = uuid.v4();

            const request: any = {
                infra_group_id: payload.siteId,
                infra_group_infra: payload.macAddress.match(/.{2}/g)?.join(':'),
                uuid: requestUuid,
                msg: {
                    "id": this.configId,
                    "jsonrpc": "2.0",
                    "method": payload.command,
                    "params": payload.data
                },
            }

            const historyCtx = {
                macAddress: payload.macAddress,
                identityId: payload.identityId,
                infraItemId: payload.infraItemId,
                uuid: requestUuid,
            };

            // Record command history immediately with IN_PROGRESS status
            await this.recordCommand({
                uuid: requestUuid,
                orgId: payload.orgId,
                venueId: payload.venueId,
                macAddress: payload.macAddress,
                infraItemId: payload.infraItemId,
                email: payload.email,
                userName: payload.userName,
                identityId: payload.identityId,
                commandName: this.resolveCommandName(payload),
                payload: request,
                status: 'IN_PROGRESS',
                createdAt: payload.createdAt,
                executedAt: payload.executedAt,
                result: {}
            }, payload.identityId);

            // CGW resolves the promise on the 2nd response (ignoreFirstSuccessResponse is always true)
            const cgwOptions: EntityRequestOptions = {...options, ignoreFirstSuccessResponse: true};

            const res = await this.cgwAPI.commandExecute(request, cgwOptions);
            this.info(`execute: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);

            if (res.success) {
                this.updateCmdHistory({
                    ...historyCtx,
                    result: res,
                    status: "COMPLETED",
                    uuid: res.uuid || requestUuid,
                });
                return {data: {id: res?.infra_group_id, message: "Command Executed successfully", ...res}, error: null};
            } else if (res.error || res.error_message) {
                const _err = res.error || res.error_message;
                const err = typeof _err === 'string' ? {message: _err, statusCode: 400} : _err;
                this.updateCmdHistory({...historyCtx, result: err, status: "FAILED", uuid: res.uuid || requestUuid});
                return {data: null, error: err};
            } else {
                return {data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}};
            }

        } catch (err) {
            if (requestUuid) {
                this.updateCmdHistory({
                    macAddress: payload.macAddress,
                    identityId: payload.identityId,
                    result: err,
                    infraItemId: payload.infraItemId,
                    status: "FAILED",
                    uuid: requestUuid,
                });
            }
            return {data: null, error: err};
        }
    }
}

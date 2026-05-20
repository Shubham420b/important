import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {BaseLogger} from "../../../logging";
import {EntityBindings} from "../keys";
import {CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings} from "../../cgw";
import {TipBindings, TipRestAPI} from "../../tip";
import {EntityRequestOptions, EntityResponsePayload, ScriptRequestPayload} from "../types";
import { KafkaBindings, KafkaProducerHandler } from "../../kafka";



@injectable({tags: {[ContextTags.KEY]: EntityBindings.ENTITY_HANDLER}, scope: BindingScope.SINGLETON})
export class EntityHandler extends BaseLogger {

    configId: number = 0;

    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,

    ) {
        super({method: 'entity', identifier: 'entity-handler'})
    }

    executeTrigger(payload: ScriptRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {
                if (this.CGW_ENABLED) {

                    this.configId = this.configId + 1;

                    // Rename serialNumber to serial in payload.script if it exists
                    if (payload.script && typeof payload.script === 'object' && payload.script.serialNumber !== undefined) {
                        payload.script.serial = payload.script.serialNumber;
                        delete payload.script.serialNumber;
                    }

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

                    const res = await this.cgwAPI.commandExecute(request, options)
                    this.info(`executeTrigger: [macAddress:${payload.macAddress}] CGW Response : ${JSON.stringify(res)}`);

                    let commandHistoryPayload = payload as any;
                    commandHistoryPayload.status = res.success ? "COMPLETED" : "FAILED";

                    commandHistoryPayload.result = res;
                    commandHistoryPayload.commandName = "SCRIPT";
                    commandHistoryPayload.payload = request;
                    commandHistoryPayload.uuid = res.uuid;

                    await this.recordCommand(commandHistoryPayload, payload.identityId);

                    if (res.success) {
                        return resolve({data: {id: res?.infra_group_id, message: "Command Executed successfully", ...res}, error: null})
                    } else if (res.error || res.error_message) {
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: CGW_ERROR_MESSAGE, statusCode: 400} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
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
                                    "Command failed to reach the target server. Please try again after sometime.", error: null
                            });
                        }
                    }

                }
            } catch (err) {
                resolve({data: null, error: err})
            }
        })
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

}

import { BindingScope, ContextTags, injectable } from "@loopback/core";
import { CGW_TYPE } from "../constant";
import { CGWRequestHandler } from './cgw-request-handler';
import { CGWBindings } from "../keys";
import { CGWRequestOptions, CGWRequestPayload, CGWResponsePayload } from "../types";

@injectable({ tags: { [ContextTags.KEY]: CGWBindings.CGW_API }, scope: BindingScope.SINGLETON })
export class CGWAPI extends CGWRequestHandler {
    commandExecute(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.COMMAND, }, options)
    }

}

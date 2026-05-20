import {BindingScope, ContextTags, injectable} from "@loopback/core";
import {CGWRequestHandler} from './cgw-request-handler';
import {CGWBindings} from "../keys";
import {CGW_TYPE, CGW_REQUEST_TIMEOUT_V2} from '../constant';
import {CGWRequestPayload, CGWRequestOptions, CGWResponsePayload} from '../types';

@injectable({tags: {[ContextTags.KEY]: CGWBindings.CGW_API}, scope: BindingScope.SINGLETON})
export class CGWAPI extends CGWRequestHandler {
  /**
     * Sends upgrade command to CGW.
     *
     * @remarks
     * This function sends a request to the CGW API to update the infrastructure.
     * It takes a payload containing the necessary information for update
     * and an optional options object for additional request settings.
     *
     * @param payload - The payload containing the necessary information for updating the infrastructure.
     * @param options - Optional settings for the request.
     *
     * @returns A Promise that resolves to the response payload from the CGW API.
     *
     */
  sendScript(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
    return this.request({...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.COMMAND, timeout: CGW_REQUEST_TIMEOUT_V2 / 1000}, options)
  }
}

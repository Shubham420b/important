import { BindingScope, ContextTags, injectable } from "@loopback/core";
import { CGW_TYPE, GGW_REQUEST_TIMEOUT_V2 } from "../constant";
import { CGWRequestHandler } from './cgw-request-handler';
import { CGWBindings } from "../keys";
import { CGWRequestOptions, CGWRequestPayload, CGWResponsePayload } from "../types";

@injectable({ tags: { [ContextTags.KEY]: CGWBindings.CGW_API }, scope: BindingScope.SINGLETON })
export class CGWAPI extends CGWRequestHandler {
    /**
     * Creates a new venue in the CGW system.
     *
     * @remarks
     * This function sends a request to the CGW API to create a new venue.
     * It takes a payload containing the necessary information for creating a venue
     * and an optional options object for additional request settings.
     *
     * @param payload - The payload containing the necessary information for creating a venue.
     * @param options - Optional settings for the request.
     *
     * @returns A Promise that resolves to the response payload from the CGW API.
     *
     */
    configure(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.COMMAND, timeout: GGW_REQUEST_TIMEOUT_V2/1000 }, options)
    }

}

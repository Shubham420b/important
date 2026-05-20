import { BindingScope, ContextTags, injectable } from "@loopback/core";
import { CGW_TYPE } from "../constant";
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
    createVenue(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.CREATE_VENUE, }, options)
    }
    /**
     * Deletes a venue in the CGW system.
     *
     * @remarks
     * This function sends a request to the CGW API to delete a venue.
     * It takes a payload containing the necessary information for identifying the venue
     * and an optional options object for additional request settings.
     *
     * @param payload - The payload containing the necessary information for identifying the venue.
     * It should include at least the `infra_group_id` properties.
     *
     * @param options - Optional settings for the request.
     *
     * @returns A Promise that resolves to the response payload from the CGW API.
     * The response payload will contain the status of the deletion operation.
     *
     *
     */
    deleteVenue(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.DELETE_VENUE, }, options)
    }
    createInfras(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.CREATE_INFRAS, }, options)
    }
    deleteInfras(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.DELETE_INFRAS, }, options)
    }

    setInfraGroupCloudHeader(payload: CGWRequestPayload, options?: CGWRequestOptions): Promise<CGWResponsePayload> {
        return this.request({ ...payload, infra_group_id: payload.infra_group_id, type: CGW_TYPE.INFRA_GROUP_CLOUD_HEADER, }, options)
    }
}

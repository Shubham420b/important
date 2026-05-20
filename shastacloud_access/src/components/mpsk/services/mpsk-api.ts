import {BindingScope, ContextTags, injectable} from "@loopback/core";
import {MPSK_TYPE} from "../constant";
import {MPSKRequestHandler} from './mpsk-request-handler';
import {MPSKBindings} from "../keys";
import {MPSKRequestOptions, MPSKRequestPayload, MPSKResponsePayload} from "../types";

@injectable({tags: {[ContextTags.KEY]: MPSKBindings.MPSK_API}, scope: BindingScope.SINGLETON})
export class MPSKAPI extends MPSKRequestHandler {

    /**
     * Adds multiple passphrases to a PAN/network in the MPSK system.
     */
    addPassphrases(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {
        return this.request({...payload, type: MPSK_TYPE.ADD_PASSPHRASES}, options)
    }

    /**
     * Updates multiple passphrases in the MPSK system.
     */
    updatePassphrases(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {
        return this.request({...payload, type: MPSK_TYPE.UPDATE_PASSPHRASES}, options)
    }

    /**
     * Updates ssid for db_name in the MPSK system.
     */
    updateSSID(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {
        return this.request({...payload, type: MPSK_TYPE.UPDATE_SSID}, options)
    }

    /**
     * Deletes multiple passphrases in the MPSK system.
     */
    deletePassphrases(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {
        return this.request({...payload, type: MPSK_TYPE.DELETE_PASSPHRASES}, options)
    }

    /**
     * Deletes all passphrases for a given network ID in the MPSK system.
     */
    deletePassphrasesByNetworkId(payload: MPSKRequestPayload, options?: MPSKRequestOptions): Promise<MPSKResponsePayload> {
        return this.request({...payload, type: MPSK_TYPE.DELETE_PASSPHRASES_BY_NETWORK_ID}, options)
    }
}

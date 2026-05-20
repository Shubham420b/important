import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../../../logging";
import { EntityBindings } from "../keys";
import { CGW_ERROR_CODE, CGW_ERROR_MESSAGE, CGWAPI, CGWBindings } from "../../cgw";
import { TipBindings, TipRestAPI } from "../../tip";
import { EntityRequestOptions, EntityRequestPayload, EntityResponsePayload } from "../types";



@injectable({ tags: { [ContextTags.KEY]: EntityBindings.ENTITY_HANDLER }, scope: BindingScope.SINGLETON })
export class EntityHandler extends BaseLogger {
    constructor(
        @inject(CGWBindings.CGW_API) private cgwAPI: CGWAPI,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(CGWBindings.CGW_ENABLED, { optional: true }) private CGW_ENABLED: boolean,

    ) {
        super({ method: 'entity', identifier: 'entity-handler' })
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
                    return resolve({data: {id: 'tip-entity-id', name: payload.name}, error: null})
                }else{
                    //return resolve({data: {id: payload.id as string, name: payload.name}, error: null})
                    return resolve(this.tipRestAPI.updateEntity(payload.id as string, {name: payload.name}))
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
                    return resolve({data: {id: 'tip-entity-id'}, error: null})
                }else{
                    //return resolve({data: {id: 'tip-entity-id'}, error: null})
                    return resolve(this.tipRestAPI.getEntity(payload.id as string))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })

    }
    /**
     * Creates a new venue based on the provided payload and options.
     *
     * @remarks
     * This function uses either the CGW or TIP API based on the `CGW_ENABLED` flag.
     * If `CGW_ENABLED` is true, it calls the `createVenue` method of the `cgwAPI` with the `infra_group_id` from the payload and options.
     * If `CGW_ENABLED` is false, it calls the `createVenue` method of the `tipRestAPI` with the `name` and `entity` from the payload.
     *
     * @param payload - The payload containing the necessary information to create a new venue.
     * @param payload.id - The ID of the venue to be created.
     * @param payload.name - The name of the venue to be created (only applicable when `CGW_ENABLED` is false).
     * @param payload.parentId - The ID of the parent entity (only applicable when `CGW_ENABLED` is false).
     * @param options - Optional request options for the API call.
     *
     * @returns A Promise that resolves to an `EntityResponsePayload` object.
     * The `EntityResponsePayload` object contains the created venue ID if the creation is successful,
     * or an error object if the creation fails.
     *
     * @throws Will throw an error if the API call fails or encounters an unexpected response.
     */
    createVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    if(payload?.venueType && payload?.venueType != 1){
                        return resolve({data: {id: (payload?.siteId || payload?.id) as number}, error: null})
                    }
                    const res = await this.cgwAPI.createVenue({infra_group_id: payload.id as number, "cloud-header":{
                            "shasta-org": payload.orgId,
                            "shasta-site-venue": payload.id 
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
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    if(payload?.venueType && payload?.venueType != 1){
                        return resolve({data: {id: (payload?.siteId || payload?.id) as number}, error: null})
                    }
                    const res = await this.cgwAPI.deleteVenue({infra_group_id: payload.id as number}, options)
                    if(res.success){
                        return resolve({data: {id: res?.infra_group_id, message: "Venue deleted successfully"}, error: null})
                    }else if(res.error || res.error_message){
                        const _err = res.error || res.error_message
                        const err = typeof _err === 'string' ? {message: _err} : _err;
                        return resolve({data: null, error: err})
                    } else {
                        return resolve({data: null, error: {message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.UNABLE_TO_PARSE_RES}})
                    }
                }else{
                    //return resolve({data: {id: payload.id as string, message: "Venue deleted successfully"}, error: null})
                    return resolve(this.tipRestAPI.deleteVenue(payload.id as string))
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
    updateVenue(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async(resolve, reject) => {
            try{
                if(this.CGW_ENABLED){
                    return resolve({data: {id: payload.id as number, name: payload.name}, error: null})
                }else{
                    return resolve(this.tipRestAPI.updateVenue(payload.id as string, { name: payload.name }))
                }
            }catch(err){
                resolve({data: null, error: err})
            }
        })
    }

    private setCloudHeader(payload: EntityRequestPayload, options?: EntityRequestOptions): Promise<EntityResponsePayload> {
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
}

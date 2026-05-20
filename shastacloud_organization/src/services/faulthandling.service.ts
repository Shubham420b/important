/***
 * 
 * Service class for Fault Handling of other dependent external service
 * @file faulthandling.service.ts
 * @description Maintain running status of other dependent service like tip provision , organization etc.
 * @author Ajay Kumawat
 * @since 18 Jan 2023
 */
import { inject } from "@loopback/core";
import { BaseLogger } from "../logging";

export const SERVICETAG = {
    ORG: 'Organization',
    VENUE: 'Venue',
    INFRA: 'Infra',
    NETWORK: 'Network',
    TIP_AUTH: 'Tip Auth',
    TIP_PROV: 'Tip Provision',
    TIP_GTW: 'Tip Gateway',
    AUTH0: 'Auth0'
}
const FaultStatusMessage = {
    UP:'Up',
    DOWN:'Down',
    OTHER: 'Something went wrong'
}
export interface FaultStatus{
    running:boolean,
    status:string,
    lastUpTime?: number,
}
interface FaultItem{
    name:string,
    status:FaultStatus,
}
export class FaultHandler extends BaseLogger{
    items:Map<string,FaultItem>
    constructor(){
        super({method:'fault',identifier:'FaultHandler'})
        this.items = new Map()
        this.init()
    }

    async init(){
        try{
            this.onQueue(SERVICETAG.AUTH0,{running:true,status:FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_AUTH, {running: true, status: FaultStatusMessage.UP})

            this.onQueue(SERVICETAG.TIP_PROV,{running:true,status:FaultStatusMessage.UP})
        }catch(e){

        }
    }
    onQueue(name:string,faultStatus:FaultStatus){
        try{
            if(!name){
                return
            }
            var faultItem:FaultItem = {name:name,status:faultStatus}
            this.items.set(name,faultItem)
        }catch(e){
            this.error(`onQueue: name: [${name}], Error: ${e}`)
        }
    }
    status(name:string): FaultStatus{
        var faultStatus:FaultStatus = {running:false,status:FaultStatusMessage.OTHER}
        try{
            if(!name){
                return faultStatus
            }
            const faultItem: FaultItem | undefined = this.items.get(name)
            if(!faultItem){
                return faultStatus
            }
            return faultItem.status
        }catch(e){
            this.error(`status: name: [${name}], Error: ${e}`)
            return faultStatus
        }
   }
}
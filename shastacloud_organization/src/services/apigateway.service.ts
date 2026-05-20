// import { BaseLogger } from "../logging";
// import { BindingScope, inject, injectable } from "@loopback/core";
// import { Request, RestBindings } from "@loopback/rest";
// import { apigwManagement } from "./aws.service";
// import PromisePool from "@supercharge/promise-pool";


// @injectable({ scope: BindingScope.TRANSIENT })
// export class APIGatewayService extends BaseLogger {
//     constructor(
//         @inject(RestBindings.Http.REQUEST, { optional: true })
//         protected req: Request,

//         ) {
//         super(req?.method || "post","system", req?.url || "URL//",Util.currentOS(req?.headers), Util.currentBrowser(req?.headers));
//     }

//     send = async (connectionId: string | string[], data: string) => {
//         return new Promise(async(resolve, reject) => {
//             try{
//                 if(Array.isArray(connectionId)){
//                    await PromisePool.withConcurrency(Math.min(40, connectionId.length))
//                     .for(connectionId)
//                     .process(async (cid: string) => {
//                         try {
//                             await this.send(cid, data);
//                         } catch (e) {
//                         }
//                     })                
//                 }else{
//                     if(!connectionId){
//                         resolve('No connectionId specified')
//                         return;
//                     }
//                     await apigwManagement.postToConnection({
//                         ConnectionId: connectionId,
//                         Data: data
//                     }).promise()
//                     resolve(true)
//                 }
                
//             }catch(e){
//                 this.error(`Error:apigwManagement: ${Util.stringifyError(e)}`)
//                 throw e
//             }
//         })
//     }
//     delete = async (connectionId: string | string[]) => {
//         return new Promise(async(resolve, reject) => {
//             try{
//                 if(Array.isArray(connectionId)){
//                    await PromisePool.withConcurrency(Math.min(40, connectionId.length))
//                     .for(connectionId)
//                     .process(async (cid: string) => {
//                         try {
//                             await this.delete(cid);
//                         } catch (e) {
//                         }
//                     })       
//                 }else{
//                     await apigwManagement.deleteConnection({
//                         ConnectionId: connectionId
//                     }).promise()
//                     resolve(true)
//                 }
//             }catch(e){
//                 this.error(`Error:apigwManagement: ${Util.stringifyError(e)}`)
//                 resolve(e?.message || e)
//             }
//         })
//     }

// }
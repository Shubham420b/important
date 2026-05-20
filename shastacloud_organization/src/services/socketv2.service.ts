// /***
//  * 
//  * Service class for socket Map
//  * @file socket.service.ts
//  * @description Service class for socket Map.
//  * @author Ajay Kumawat
//  * @since 27 July 2022
//  */
// import axios from 'axios';
// import { Server, Socket } from 'socket.io';
// import { ws } from '../websockets/decorators/websocket.decorator';
// import { BaseLogger } from '../logging';
// import { DefaultEventsMap } from 'socket.io/dist/typed-events';
// import { BindingScope, injectable } from '@loopback/core';

// type sessionIdType = `${number}`
// type SocketOrgRel = Map<sessionIdType, Set<string>>
// type SocketsWithOrg = { orgId: string | number, socketIds: string[] }
// export type SocketInfo = {
//     identityId: string,
//     sockets: SocketOrgRel,
//     total(): number,
//     socketList(orgId?: number): SocketsWithOrg[]
//     switch(orgId: sessionIdType, socketId: string): void
// }

// export type SocketMap = Map<string, SocketInfo>

// function vfunForSocketCount(this: SocketInfo): number {
//     let count = 0;
//     this.sockets?.forEach((socketOrg, key) => {
//         //console.log(`key `, key, ' sockets ', socketOrg)
//         count += socketOrg.size
//     })
//     return count;
// }
// function vfunForSocketList(this: SocketInfo, orgId?: number): SocketsWithOrg[] {
//     let sList: SocketsWithOrg[] = [];
//     if (orgId) {
//         let sockets = this.sockets.get(orgId.toString() as sessionIdType);
//         if (sockets?.size) {
//             sList.push({ orgId: orgId, socketIds: Array.from(sockets) })
//         }
//     } else {
//         this.sockets?.forEach((value, key) => {
//             sList.push({ orgId: key, socketIds: Array.from(value) })
//         })
//     }
//     return sList;
// }

// function vfunForSwitches(this: SocketInfo, orgId: sessionIdType, socketId: string): void {
//     let isDifferent = false;
//     this.sockets?.forEach((value, key) => {
//         if (value.has(socketId) && key !== orgId) {
//             isDifferent = true
//             value.delete(socketId);
//             if (!value.size) {
//                 this.sockets.delete(key)
//             } else {
//                 this.sockets.set(key, value)
//             }
//         }
//     })
//     if (isDifferent) {
//         let socket = this.sockets.get(orgId)
//         if (socket) {
//             socket.add(socketId)
//         } else {
//             this.sockets.set(orgId, new Set([socketId]))
//         }
//     }
//     console.log(this.total())
// }

// let items: SocketMap = new Map()

// @injectable({ scope: BindingScope.TRANSIENT })
// export class SocketService extends BaseLogger {
//     private nsp: Server
//     constructor(
//         @ws.namespace('eventNsp') nsp: Server,
//     ) {
//         super('websocket', 'SocketMap', "URL//")
//         this.nsp = nsp;
//     }
//     /**
//      * Emit message to all connected socket with given identityId.
//      * @access private
//      * @example
//      * socketService._emit("b2a75da0-2484-11ee-b6fd-87efb20cf857", ["q9Y3u_wwOB_Qw77TAAAD"], {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
//      * 
//      * @param identityId this identityId will receive message
//      * @param socketIds socketId list
//      * @param message message body
//      * @returns
//      */
//     private _emit = (identityId: string, socketIds: string[], message: SocketPayload) => {
//         try {
//             this.nsp.to(socketIds).emit('message', JSON.stringify(message));
//         } catch (e) {
//             this.error(`emit: [${identityId}] Error: ${e}`)
//         }
//     }
//     /**
//      * Emit message to all connected socket with given identityId.
//      * @access public
//      * @example
//      * socketService.notifyByIdentityId("b2a75da0-2484-11ee-b6fd-87efb20cf857", {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
//      * 
//      * @param identityId this identityId will receive message
//      * @param message message body
//      * @returns
//      */
//     notifyByIdentityId = (identityId: string | string[], message: SocketPayload) => {
//         try {
//             if (Array.isArray(identityId)) {
//                 identityId.map(_identityId => this.notifyByIdentityId(_identityId, message))
//                 return
//             }
//             const socketInfo = items.get(identityId);
//             if (!socketInfo) {
//                 return;
//             }
//             socketInfo
//                 .socketList()
//                 .map(socketsWithOrg => {
//                     let payload = { ...message }
//                     payload.orgId = socketsWithOrg.orgId
//                     this._emit(identityId, socketsWithOrg.socketIds, payload)
//                 })
//         } catch (e) {
//             this.error(`notifyByIdentityId: [${identityId}] Error: ${e}`)
//         }
//     }
//     notifyByIdentityIdwithActiveOrg = (identityId: string, orgId: number, message: SocketPayload) => {
//         try {
            
//             const socketInfo = items.get(identityId);
//             if (!socketInfo || !orgId) {
//                 return;
//             }
//             socketInfo
//                 .socketList()
//                 .map(socketsWithOrg => {
//                     if (orgId == socketsWithOrg.orgId){
//                         this._emit(identityId, socketsWithOrg.socketIds, message)
//                     }
//                 })
//         } catch (e) {
//             this.error(`notifyByIdentityId: [${identityId}] Error: ${e}`)
//         }
//     }
//     /**
//      * Emit message to all connected socket with given orgId.
//      * @access public
//      * @example
//      * socketService.notifyByorgId("b2a75da0-2484-11ee-b6fd-87efb20cf857", {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
//      * 
//      * @param orgId this identityId will receive message
//      * @param message message body
//      * @returns
//      */
//     notifyByorgId = (orgId: number, message: SocketPayload) => {
//         try {
//             for (let [key, value] of items.entries()) {
//                 value
//                     .socketList(orgId)
//                     .map(socketsWithOrg => {
//                         let payload = { ...message }
//                         payload.orgId = socketsWithOrg.orgId
//                         this._emit(key, socketsWithOrg.socketIds, payload)
//                     })
//             }
//         } catch (e) {
//             this.error(`notifyByorgId: [${orgId}] Error: ${e}`)
//         }

//     }
// }
// @injectable({ scope: BindingScope.TRANSIENT })
// export class SocketConsumer extends BaseLogger {
//     constructor(
//     ) {
//         console.log(`SocketConsumer`)
//         super('websocket', 'SocketMap', "URL//")
//     }
//     onConnection = (socket: Socket<DefaultEventsMap, DefaultEventsMap, DefaultEventsMap, any>): void => {
//         let sessionId: sessionIdType = `${socket?.data?.info?.sessionId || 0}`

//         if (socket?.data?.info?.identityId) {
//             this.onQueue({
//                 identityId: socket?.data?.info?.identityId,
//                 socketId: socket.id,
//                 sessionId
//             })
//         } else {
//             socket.disconnect(true)
//         }

//         socket.on('disconnect', () => {
//             this.onDequeue({
//                 identityId: socket?.data?.info?.identityId,
//                 socketId: socket.id,
//                 sessionId
//             })
//         });
//         socket.on('switch', async (data: string) => {
//             this.onSwitch({
//                 identityId: socket?.data?.info?.identityId, socketId: socket.id,
//                 token: socket?.data?.token,
//                 data
//             }, (isSuccess: boolean, newSessionId?: sessionIdType) => {
//                 if (isSuccess && newSessionId) {
//                     sessionId = newSessionId
//                 } else {
//                     socket.disconnect(true);
//                 }
//             })
//         })
//     }
//     callAPI(token: string, sessionId: number = 0, method: string, url: string): Promise<MAPI> {
//         return new Promise<MAPI>(async (resolve, reject) => {
//             const apiReq = {
//                 method: method,
//                 url: url,
//                 headers: sessionId ? {
//                     authorization: token,
//                     'x-api-key': sessionId
//                 } :
//                     {
//                         authorization: token,
//                     }
//             };

//             try {
//                 let res = await axios(apiReq);
//                 const ret: MAPI = {
//                     data: res.data,
//                     error: null
//                 };
//                 resolve(ret)
//             } catch (e) {
//                 const ret: MAPI = {
//                     data: null,
//                     error: e
//                 };
//                 resolve(ret);
//             }
//         })




//     }
//     private onQueue = (payload: { identityId: string, socketId: string, sessionId: sessionIdType }): void => {
//         try {
//             this.info(`onConnection [${payload?.identityId}] connected, socketId: ${payload.socketId}`);
//             let _socketInfo: SocketInfo | undefined = items.get(payload.identityId)
//             if (_socketInfo) {
//                 let _socketOrg = _socketInfo.sockets.get(payload.sessionId)
//                 if (_socketOrg) {
//                     _socketOrg.add(payload.socketId)
//                 } else {
//                     _socketOrg = new Set([payload.socketId])
//                 }
//                 _socketInfo.sockets.set(payload.sessionId, _socketOrg)
//                 items.set(payload.identityId, _socketInfo)
//                 this.info(`onQueue: [${payload.identityId}] append, socket: ${JSON.stringify(payload)} socketCount: ${_socketInfo.total()}`)
//             } else {
//                 let socketInfo: SocketInfo = {
//                     identityId: payload.identityId,
//                     sockets: new Map(),
//                     total: vfunForSocketCount,
//                     socketList: vfunForSocketList,
//                     switch: vfunForSwitches
//                 }
//                 socketInfo.sockets.set(payload.sessionId, new Set([payload.socketId]))
//                 items.set(socketInfo.identityId, socketInfo)
//                 this.info(`onQueue: [${socketInfo.identityId}] add, socket: ${JSON.stringify(payload)} socketCount: ${socketInfo.total()}`)
//             }
//         } catch (e) {
//             this.error(`onQueue: [${payload.identityId}] Error: ${e}`)
//         }
//     }

//     private onDequeue = (payload: { identityId: string, socketId: string, sessionId: sessionIdType }): void => {
//         try {
//             this.info(`onDisconnect: socketId: ${payload.socketId} An Identity disconnected`);
//             let _socketInfo: SocketInfo | undefined = items.get(payload.identityId)
//             if (_socketInfo) {
//                 let _socketOrg = _socketInfo.sockets?.get(payload.sessionId)
//                 if (_socketOrg) {
//                     if (!_socketOrg.has(payload.socketId)) {
//                         _socketInfo.sockets?.forEach((value, key) => {
//                             if (value.has(payload.socketId)) {
//                                 value.delete(payload.socketId);
//                                 if (!value.size) {
//                                     _socketInfo?.sockets.delete(key)
//                                 } else {
//                                     _socketInfo?.sockets.set(key, value)
//                                 }
//                             }
//                         })

//                     } else {
//                         _socketOrg.delete(payload.socketId)
//                         if (!_socketOrg.size) {
//                             _socketInfo.sockets?.delete(payload.sessionId)
//                         } else {
//                             _socketInfo.sockets?.set(payload.sessionId, _socketOrg)
//                         }
//                     }


//                     let total = _socketInfo.total()
//                     this.info(`onDequeue: [${payload.identityId}] Removing  socket ${payload.socketId}, remainingSocketCount: ${total}`)
//                     if (!total) {
//                         items.delete(payload.identityId)
//                     } else {
//                         items.set(payload.identityId, _socketInfo)
//                     }
//                 }
//             }
//         } catch (e) {
//             this.error(`onDequeue: ${payload.socketId}, Error: ${e}`)
//         }
//     }
//     private onSwitch = (payload: { identityId: string, socketId: string, token: string, data: string }, callback: (isSuccess: boolean, newSessionId?: sessionIdType) => void): void => {
//         try {
//             let _data = JSON.parse(payload.data)
//             if (_data?.orgId) {
//                 let newSessionId: sessionIdType = `${_data?.orgId}`
//                 this.callAPI(payload.token, _data?.orgId, 'GET', `http://localhost:${process.env.PORT}/api/v1/organization/${_data?.orgId}/validate`)
//                     .then(result => {
//                         if (!result.error) {
//                             this.info(`onSwitch: socketId: ${payload.socketId} An Identity switch to new Org ${newSessionId}`);
//                             let socketInfo = items.get(payload.identityId)
//                             if (socketInfo) {
//                                 socketInfo.switch(newSessionId, payload.socketId)
//                                 callback(true, newSessionId)

//                             }
//                         } else {
//                             let error = Util.getInternalError(result.error)
//                             if (error?.statusCode === 401) {
//                                 callback(false)
//                             }
//                             this.error(`onSwitch socketId: ${payload.socketId}: Error ${Util.stringifyError(error)} `)
//                         }
//                     }).catch(err => {

//                     })

//             }
//         } catch (e) {
//             this.error(`onSwitch: ${payload.socketId}, Error: ${e}`)
//         }

//     }

// }
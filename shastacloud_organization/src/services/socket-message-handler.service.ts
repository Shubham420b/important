
import { Server } from 'socket.io';
import { ws } from '../websockets/decorators/websocket.decorator';
import { BaseLogger } from '../logging';
import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { ProviderBindings, ServiceBindings } from '../keys';

@injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: ServiceBindings.SOCKET_MESSAGE_HANDLER},
})
export class SocketMessageHandler extends BaseLogger {
    private nsp: Server
    constructor(
        @ws.namespace('eventNsp') nsp: Server,
        @inject(ProviderBindings.SOCKET_MAP) private socketMap: SocketMap
    ) {
        super({method: 'websocket', identifier: 'SocketMap',log_level: 'error'})
        this.nsp = nsp;
    }
    /**
     * Emit message to all connected socket with given identityId.
     * @access private
     * @example
     * socketService._emit("b2a75da0-2484-11ee-b6fd-87efb20cf857", ["q9Y3u_wwOB_Qw77TAAAD"], {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
     * 
     * @param identityId this identityId will receive message
     * @param socketIds socketId list
     * @param message message body
     * @returns
     */
    private _emit = (identityId: string, socketIds: string[], message: SocketPayload) => {
        try {
            this.nsp.to(socketIds).emit('message', JSON.stringify(message));
        } catch (e) {
            this.error(`emit: [${identityId}] Error: `,e)
        }
    }
    /**
     * Emit message to all connected socket with given identityId.
     * @access public
     * @example
     * socketService.notifyByIdentityId("b2a75da0-2484-11ee-b6fd-87efb20cf857", {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
     * 
     * @param identityId this identityId will receive message
     * @param message message body
     * @returns
     */
    notifyByIdentityId = (identityId: string | string[], message: SocketPayload) => {
        this.debug("notifyByIdentityId: identityId: ", identityId, " message: ", message)
        try {
            if (Array.isArray(identityId)) {
                identityId.map(_identityId => this.notifyByIdentityId(_identityId, message))
                return
            }
            const socketInfo = this.socketMap.get(identityId);
            if (!socketInfo) {
                this.debug(`notifyByIdentityId: [${identityId}]: No socket info found`)
                return;
            }
            socketInfo
                .socketList()
                .map(socketsWithOrg => {
                    let payload = { ...message }
                    payload.orgId = socketsWithOrg.orgId
                    this._emit(identityId, socketsWithOrg.socketIds, payload)
                    this.info(`socket message sent, orgId: ${payload.orgId}: identityId: ${identityId}`);
                })
        } catch (e) {
            this.error(`notifyByIdentityId: [${identityId}] Error: `,e)
        }
    }
    notifyByIdentityIdwithActiveOrg = (identityId: string, orgId: number, message: SocketPayload) => {
        try {
            this.debug("notifyByIdentityIdwithActiveOrg: identityId: ", identityId, "orgId: ",orgId, " message: ", message)
            if (!orgId) {
                this.debug(`notifyByIdentityIdwithActiveOrg [${identityId}][${orgId}]: No orgId received`)
                return;
            }
            const socketInfo = this.socketMap.get(identityId);
            if (!socketInfo) {
                this.debug(`notifyByIdentityIdwithActiveOrg [${identityId}][${orgId}]: No socket info found`)
                return;
            }
            socketInfo
                .socketList()
                .map(socketsWithOrg => {
                    if (orgId == socketsWithOrg.orgId){
                        this._emit(identityId, socketsWithOrg.socketIds, message)
                        this.info(`socket message sent, orgId: ${orgId}: identityId: ${identityId}`);
                    }
                })
        } catch (e) {
            this.error(`notifyByIdentityIdwithActiveOrg: [${identityId}][${orgId}] Error: `,e)
        }
    }
    /**
     * Emit message to all connected socket with given orgId.
     * @access public
     * @example
     * socketService.notifyByorgId("b2a75da0-2484-11ee-b6fd-87efb20cf857", {category:"AP_STATUS", data:{status:"online", serialNumber:"d4babaa13aa0"}})
     * 
     * @param orgId this identityId will receive message
     * @param message message body
     * @returns
     */
    notifyByorgId = (orgId: number, message: SocketPayload) => {
        try {
            this.debug("notifyByorgId: orgId: ",orgId, " message: ", message)
            if (!orgId) {
                this.debug(`notifyByorgId orgId: ${orgId}: No orgId received`)
                return;
            }
            for (let [key, value] of this.socketMap.entries()) {
                value
                    .socketList(orgId)
                    .map(socketsWithOrg => {
                        let payload = { ...message }
                        payload.orgId = socketsWithOrg.orgId
                        this._emit(key, socketsWithOrg.socketIds, payload)
                        this.info(`socket message sent, orgId: ${payload.orgId}: identityId: ${key}`);
                    })
            }
        } catch (e) {
            this.error(`notifyByorgId: [${orgId}] Error: `,e)
        }
    }
}

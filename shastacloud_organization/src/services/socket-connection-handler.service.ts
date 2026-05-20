import { BindingScope, ContextTags, inject, injectable } from "@loopback/core"
import { BaseLogger } from "../logging"
import { ServiceBindings, ProviderBindings } from "../keys"
import { Socket } from 'socket.io';
import { DefaultEventsMap } from 'socket.io/dist/typed-events';
import { APIBaseClient, APIClientBindings } from "../components";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: ServiceBindings.SOCKET_CONNECTION_HANDLER},
})
export class SocketConnectionHandler extends BaseLogger {
    constructor(
        @inject(ProviderBindings.SOCKET_MAP) private socketMap: SocketMap,
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient
    ) {
        super({method: 'websocket', identifier: 'SocketMap',log_level: 'error'});
    }
    onConnection = (socket: Socket<DefaultEventsMap, DefaultEventsMap, DefaultEventsMap, any>): void => {
        //this.debug('onConnection: ',socket)
        let sessionId: sessionIdType = `${socket?.data?.info?.sessionId || 0}`

        if (socket?.data?.info?.identityId) {
            this.onQueue({
                identityId: socket?.data?.info?.identityId,
                socketId: socket.id,
                sessionId
            })
        } else {
            socket.disconnect(true)
        }

        socket.on('disconnect', () => {
            this.onDequeue({
                identityId: socket?.data?.info?.identityId,
                socketId: socket.id,
                sessionId
            })
        });
        socket.on('switch', async (data: string) => {
            this.onSwitch({
                identityId: socket?.data?.info?.identityId, socketId: socket.id,
                token: socket?.data?.token,
                data
            }, (isSuccess: boolean, newSessionId?: sessionIdType) => {
                if (isSuccess && newSessionId) {
                    sessionId = newSessionId
                } else {
                    socket.disconnect(true);
                }
            })
        })
    }
    
    private onQueue = (payload: { identityId: string, socketId: string, sessionId: sessionIdType }): void => {
        try {
            this.info(`onConnection [${payload?.identityId}] connected, socketId: ${payload.socketId}`);
            let _socketInfo: SocketInfo | undefined = this.socketMap.get(payload.identityId)
            if (_socketInfo) {
                let _socketOrg = _socketInfo.sockets.get(payload.sessionId)
                if (_socketOrg) {
                    _socketOrg.add(payload.socketId)
                } else {
                    _socketOrg = new Set([payload.socketId])
                }
                _socketInfo.sockets.set(payload.sessionId, _socketOrg)
                this.socketMap.set(payload.identityId, _socketInfo)
                this.debug(`onQueue: [${payload.identityId}] append, socket: ${JSON.stringify(payload)} socketCount: ${_socketInfo.total()}`)
            } else {
                let socketInfo: SocketInfo = {
                    identityId: payload.identityId,
                    sockets: new Map(),
                    total: vfunForSocketCount,
                    socketList: vfunForSocketList,
                    switch: vfunForSwitches
                }
                socketInfo.sockets.set(payload.sessionId, new Set([payload.socketId]))
                this.socketMap.set(socketInfo.identityId, socketInfo)
                this.debug(`onQueue: [${socketInfo.identityId}] add, socket: ${JSON.stringify(payload)} socketCount: ${socketInfo.total()}`)
            }
        } catch (e) {
            this.error(`onQueue: [${payload.identityId}] Error: `,e)
        }
    }

    private onDequeue = (payload: { identityId: string, socketId: string, sessionId: sessionIdType }): void => {
        try {
            this.info(`onDisconnect: socketId: ${payload.socketId} An Identity disconnected`);
            let _socketInfo: SocketInfo | undefined = this.socketMap.get(payload.identityId)
            if (_socketInfo) {
                let _socketOrg = _socketInfo.sockets?.get(payload.sessionId)
                if (_socketOrg) {
                    if (!_socketOrg.has(payload.socketId)) {
                        _socketInfo.sockets?.forEach((value, key) => {
                            if (value.has(payload.socketId)) {
                                value.delete(payload.socketId);
                                if (!value.size) {
                                    _socketInfo?.sockets.delete(key)
                                } else {
                                    _socketInfo?.sockets.set(key, value)
                                }
                            }
                        })

                    } else {
                        _socketOrg.delete(payload.socketId)
                        if (!_socketOrg.size) {
                            _socketInfo.sockets?.delete(payload.sessionId)
                        } else {
                            _socketInfo.sockets?.set(payload.sessionId, _socketOrg)
                        }
                    }


                    let total = _socketInfo.total()
                    this.debug(`onDequeue: [${payload.identityId}] Removing  socket ${payload.socketId}, remainingSocketCount: ${total}`)
                    if (!total) {
                        this.socketMap.delete(payload.identityId)
                    } else {
                        this.socketMap.set(payload.identityId, _socketInfo)
                    }
                }
            }
        } catch (e) {
            this.error(`onDequeue: ${payload.socketId}, Error: `,e)
        }
    }
    private onSwitch = (payload: { identityId: string, socketId: string, token: string, data: string }, callback: (isSuccess: boolean, newSessionId?: sessionIdType) => void): void => {
        const {identityId, socketId, token, data} = payload
        try {
            //this.debug(`onSwitch: socketId: ${socketId} An Identity ${identityId} data: `,data);
            let _data =  typeof data == 'string'  ? JSON.parse(data) : data;
            if (_data?.orgId) {
                let newSessionId: sessionIdType = `${_data?.orgId}`
                this.apiClient.callAPI({method: 'GET', url: `http://localhost:${process.env.PORT}/api/v1/organization/${_data?.orgId}/validate`, headers: {authorization: token, 'session-id': _data?.orgId}})
                    .then(result => {
                        if (!result.error) {
                            this.debug(`onSwitch: socketId: ${payload.socketId} An Identity ${identityId} switch to new Org ${newSessionId}`);
                            let socketInfo = this.socketMap.get(payload.identityId)
                            if (socketInfo) {
                                socketInfo.switch(newSessionId, payload.socketId)
                                callback(true, newSessionId)
                            }
                        } else {
                            let error = Util.getInternalError(result.error)
                            if (error?.statusCode === 401) {
                                callback(false)
                            }
                            this.debug(`onSwitch socketId: ${socketId}: Error `,error)
                        }
                    }).catch(e => {
                        this.error(`onSwitch: ${socketId}, api call Error: `,e);
                        callback(false);
                    })
            }
        } catch (e) {
            this.error(`onSwitch: ${socketId}, identityId:${identityId} data: `,data,` Error: `,e)
        }

    }

}

function vfunForSocketCount(this: SocketInfo): number {
    let count = 0;
    this.sockets?.forEach((socketOrg, key) => {
        //console.log(`key `, key, ' sockets ', socketOrg)
        count += socketOrg.size
    })
    return count;
}
function vfunForSocketList(this: SocketInfo, orgId?: number): SocketsWithOrg[] {
    let sList: SocketsWithOrg[] = [];
    if (orgId) {
        let sockets = this.sockets.get(orgId.toString() as sessionIdType);
        if (sockets?.size) {
            sList.push({ orgId: orgId, socketIds: Array.from(sockets) })
        }
    } else {
        this.sockets?.forEach((value, key) => {
            sList.push({ orgId: key, socketIds: Array.from(value) })
        })
    }
    return sList;
}

function vfunForSwitches(this: SocketInfo, orgId: sessionIdType, socketId: string): void {
    let isDifferent = false;
    this.sockets?.forEach((value, key) => {
        if (value.has(socketId) && key !== orgId) {
            isDifferent = true
            value.delete(socketId);
            if (!value.size) {
                this.sockets.delete(key)
            } else {
                this.sockets.set(key, value)
            }
        }
    })
    if (isDifferent) {
        let socket = this.sockets.get(orgId)
        if (socket) {
            socket.add(socketId)
        } else {
            this.sockets.set(orgId, new Set([socketId]))
        }
    }
}
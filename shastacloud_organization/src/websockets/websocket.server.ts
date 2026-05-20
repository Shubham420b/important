/***
 * 
 * Websocket class for server
 * @file websocket.server.ts
 * @description Websocket class for server.
 * @author Ajay Kumawat
 * @since 27 July 2022
 */
import { Constructor, Context, inject } from '@loopback/context';
import { HttpServer } from '@loopback/http-server';
import { Server, Socket } from 'socket.io';
import { getWebSocketMetadata, WebSocketMetadata } from "./decorators/websocket.decorator";
import { SocketConnectionHandler } from '../services';

const SocketIOServer = require("socket.io");


/* eslint-disable @typescript-eslint/no-explicit-any */
export type SockIOMiddleware = (
    socket: Socket,
    fn: (err?: any) => void,
) => void;

/**
 * A websocket server
 */
export class WebSocketServer extends Context {
    private io: Server;
    public socketConnectionHandler: SocketConnectionHandler
    constructor(
        public ctx: Context,
        public readonly httpServer: HttpServer,
      ) {
        super(ctx);
        this.io = SocketIOServer();
        ctx.bind('ws.server').to(this.io);
    }
    /**
     * Register a sock.io middleware function
     * @param fn
     */
    use(fn: SockIOMiddleware) {
        return this.io.use(fn);
    }
    
    /**
     * Register a websocket controller
     * @param ControllerClass
     * @param meta
     */
    route(ControllerClass: Constructor<any>, meta?: WebSocketMetadata | string | RegExp) {
        if (meta instanceof RegExp || typeof meta === 'string') {
            meta = { namespace: meta } as WebSocketMetadata;
        }
        if (meta == null) {
            meta = getWebSocketMetadata(ControllerClass) as WebSocketMetadata;
        }
        const nsp = (meta && meta.namespace) ? this.io.of(meta.namespace) : this.io;
        if (meta && meta.name) {
            this.ctx.bind(`ws.namespace.${meta.name}`).to(nsp);
        }
        /* eslint-disable @typescript-eslint/no-misused-promises */
        nsp.use((socket, next) => {
            try {
                const token: string = socket.handshake?.auth?.Authorization;
                if (!token) {
                    next(new Error('No Authorization token found'));
                } else {
                    this.socketConnectionHandler.apiClient.callAPI({method: 'POST', url: `http://localhost:${process.env.PORT}/api/v1/identity/authorize`, headers: {authorization: token}})
                    .then(response => {
                        if(response.error){
                            const err = Util.getInternalError(response.error);
                            next(new Error(err?.statusCode == 401 ? 'Invalid token received' : err.message))
                            return
                        }
                        socket.data = { info: Util._objectWithProperties(response.data,['identityId','sessionId']), token: token };
                        next();
                    })
                    .catch(error => {
                        next(new Error(error));
                    })
                  
                }

            } catch (e) {
                console.log(e)
                next(e);
            }
        });
        nsp.on('connection', this.socketConnectionHandler.onConnection)
        return nsp;
    }

    /**
     * Start the websocket server
     */
    async start(httpServer: HttpServer) {
        const server = (httpServer as any).server;
        this.io.attach(server, { cors: { origin: '*' } });

    }

    /**
     * Stop the websocket server
     */
    async stop() {
        const close = new Promise<void>((resolve, reject) => {
            this.io.close(() => {
                resolve();
            });
        });
        await close;
    }
}

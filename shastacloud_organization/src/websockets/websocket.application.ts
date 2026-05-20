/***
 * 
 * Websocket class for application
 * @file websocket.application.ts
 * @description Websocket class for application.
 * @author Ajay Kumawat
 * @since 27 July 2022
 */
import { ApplicationConfig } from '@loopback/core';
import { HttpServer } from '@loopback/http-server';
import { RestApplication } from '@loopback/rest';
import { WebSocketServer } from "./websocket.server";
import { Constructor } from "@loopback/context";
import { Namespace } from "socket.io";
import { SocketConnectionHandler } from '../services';

export { ApplicationConfig };

export class WebsocketApplication extends RestApplication {
    readonly wsServer: WebSocketServer;

    constructor(options: ApplicationConfig = {}) {
        super(options);
        this.wsServer = new WebSocketServer(this, this.restServer.httpServer ? this.restServer.httpServer : new HttpServer(this.requestHandler, options.websocket))
    }
    public _addSocketConnHandler(handler: SocketConnectionHandler): void {
        if(!this.wsServer.socketConnectionHandler)
            this.wsServer.socketConnectionHandler = handler
    }
    public websocketRoute(controllerClass: Constructor<any>, namespace?: string | RegExp): Namespace {
        return this.wsServer.route(controllerClass, namespace) as Namespace;
    }
    public async start(): Promise<void> {
        await super.start();
        await this.wsServer.start(this.restServer.httpServer ? this.restServer.httpServer : new HttpServer(this.requestHandler, {}));
    }
    public async stop(): Promise<void> {
        await this.wsServer.stop();
        await super.stop();
    }
}

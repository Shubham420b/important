import {  SocketMessageHandler, SocketConnectionHandler } from "../services";
import { createBinding } from "./bind-util";

const serviceBinding = createBinding('services')

export namespace ServiceBindings {
    export const SOCKET_CONNECTION_HANDLER = serviceBinding<SocketConnectionHandler>('SocketConnectionHandler')
    export const SOCKET_MESSAGE_HANDLER = serviceBinding<SocketMessageHandler>('SocketMessageHandler')
}

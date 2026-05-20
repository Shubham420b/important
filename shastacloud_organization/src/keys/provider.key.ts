import { MulterUploader, UEMap } from "../types";
import { createBinding } from "./bind-util";

const providerBinding = createBinding('providers')

export namespace ProviderBindings {
    export const SOCKET_MAP = providerBinding<SocketMap>('SocketMap')
    export const MULTER_UPLOADER = providerBinding<MulterUploader>('MulterUploader')   
    export const UE_MAP = providerBinding<UEMap>('UEMap')
}

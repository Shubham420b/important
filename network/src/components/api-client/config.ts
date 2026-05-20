import { APIClientBindings } from "./keys";
import { APIHeaders, APIInfo } from "./types";

export const ConfigMap = {
    [APIClientBindings.HEADERS.key]: (options?: {}):APIHeaders => {
        return {
            token: '',
            sessionId: 0,
            ...options
        }
    },
    [APIClientBindings.HEADERS.key]: (options?: {}):APIInfo => {
        return {
            method: 'get',
            url: 'url',
            os: 'os',
            browser: 'browser',
            ...options
        }
    },
}

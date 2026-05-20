export type RequestOptions = { method: string, url: string, data?: any, headers?: { authorization?: string, ['session-id']?: number, [header: string]: any }, requestTimeoutMS?: number, ignoreSSL?: boolean }
export type APIHeaders = {
    token?: string
    sessionId?: number
}

export type APIInfo = {
    method?: string,
    url?: string,
    os?: string,
    browser?: string
}

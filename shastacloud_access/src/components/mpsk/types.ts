export type MPSKTopicInfoMap = Map<string, {
    groupId: string,
    memberId: string,
    timestamp: number
}>

export type MPSKRequestMap = Map<string, {resolve: Function, reject: Function, timeout: NodeJS.Timeout}>

export type MPSKRequestPayload = {
    type?: string,
    uuid?: string,
    db_name?: string,
    ssids?: string[],
    entry_list?: any[],
    
    [key: string]: any
}

export type MPSKResponsePayload = {
    type: string,
    uuid?: string,
    success?: boolean,
    error_message?: string,
    
    [key: string]: any
}

export type MPSKRequestOptions = {
    identityId?: string,
    requestTimeoutMS?: number,
    callback?: Function
}

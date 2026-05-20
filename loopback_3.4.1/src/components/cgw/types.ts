export type CGWTopicInfoMap = Map<string, {
    groupId: string,
    memberId: string,
    timestamp: number,
    partition: number[]}>

export type CGWRequestMap = Map<string, {resolve: Function, reject: Function, timeout: NodeJS.Timeout}>

export type CGWRequestV2Map = Map<string, {resolve?: Function, reject?: Function, timeout: NodeJS.Timeout}>

export type CGWSitePartitionMap = Map<number, number>

export type CGWRequestPayload = {
    type?: string,
    infra_group_id: number,
    infra_group_infras?: string[],
    infra_group_infra?: string,
    msg?: object
    timeout?: number,
    uuid?: string,
    "cloud-header"?:{
        "shasta-infra"?: number,
        "shasta-infra-category"?: number,
        "shasta-venue"?: number,
        "shasta-org"?: number,
        "shasta-site-venue"?: number
    }

    [key: string]: any
}

export type CGWResponsePayload = {
    type: string,
    infra_group_id: number,

    uuid?: string,
    success?: boolean,
    error_message?: string,

    [key: string]: any
}

export type CGWRequestOptions = {
    identityId?: string,
    requestTimeoutMS?: number,
    ignoreFirstSuccessResponse?: boolean

    requestTimeoutV2MS?: number,
    callback?: Function
}

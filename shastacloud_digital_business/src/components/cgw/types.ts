export type CGWTopicInfoMap = Map<string, {
    groupId: string,
    memberId: string,
    timestamp: number,
    partition: number[]
}>

export type CGWRequestMultiEntry = {
  attempts: number;
  timeout: NodeJS.Timeout;
};

export type CGWRequestMap = Map<string, {resolve: Function, reject: Function, timeout: NodeJS.Timeout}>

export type CGWRequestV2Map = Map<string, {resolve?: Function, reject?: Function, timeout: NodeJS.Timeout}>

export type CGWRequestMultiMap = Map<string, CGWRequestMultiEntry>;

export type CGWSitePartitionMap = Map<number, string>

export type CGWRequestPayload = {
    type?: string,
    infra_group_id: number,
    infra_group_infra?: string,
    msg?: object
    timeout?: number,
    uuid?: string

    [key: string]: any
}

export type CGWResponsePayload = {
    type: string,
    infra_group_id: number,

    uuid?: string,
    success?: boolean,
    error_message?: string,
    payload?: string | object

    [key: string]: any
}

export type CGWRequestOptions = {
    identityId?: string,
    requestTimeoutMS?: number,

    requestTimeoutV2MS?: number,
    callback?: Function
}

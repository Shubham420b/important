import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { APIClientBindings } from '../keys';
import { APIHeaders, RequestOptions } from '../types';
import { API_REQUEST_TIMEOUT } from '../constants';
import { APIClient } from './api-client.service';

@injectable({
    scope: BindingScope.REQUEST,
    tags: { [ContextTags.KEY]: APIClientBindings.CLIENT_REQ },
})
export class APIClientReq extends APIClient {
    constructor(
        @inject(APIClientBindings.HEADERS, { optional: true }) public headers: APIHeaders,
    ) {
        super()
    }
    interMicroServiceCallUsingReq(options: RequestOptions): Promise<MAPI> {
        return this.callAPI({ requestTimeoutMS: API_REQUEST_TIMEOUT, headers: { authorization: `Bearer ${this.headers.token}`, 'session-id': this.headers.sessionId, ...options?.headers }, ...Util._objectWithoutProperties(options, ['headers']), })
    }
    interMicroServiceCallUsingReqWithSingleFlight(options: RequestOptions): Promise<MAPI> {
        return this.invokeSingleFlight({ requestTimeoutMS: API_REQUEST_TIMEOUT, headers: { authorization: `Bearer ${this.headers.token}`, 'session-id': this.headers.sessionId, ...options?.headers }, ...Util._objectWithoutProperties(options, ['headers']), })
    }

}

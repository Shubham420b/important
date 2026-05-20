import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { APIClientBindings } from '../keys';
import { APIHeaders, RequestOptions } from '../types';
import { API_REQUEST_TIMEOUT } from '../constants';
import { APIBaseClient } from './api-base-client.service';

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: APIClientBindings.CLIENT },
})
export class APIClient extends APIBaseClient {
    private token: string = process.env.TOKEN_SECRET_KEY as string;
    constructor(){
     super()   
    }
    interMicroServiceCall(options: RequestOptions): Promise<MAPI> {
        return this.callAPI({ requestTimeoutMS: API_REQUEST_TIMEOUT, headers: { authorization: 'Bearer ' + this.token, ...options?.headers }, ...Util._objectWithoutProperties(options, ['headers']) })
    }
    interMicroServiceCallWithSingleFlight(options: RequestOptions): Promise<MAPI> {
        return this.invokeSingleFlight({ requestTimeoutMS: API_REQUEST_TIMEOUT, headers: { authorization: 'Bearer ' + this.token, ...options?.headers }, ...Util._objectWithoutProperties(options, ['headers']) })
    }
}

import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { TipBindings } from '../keys';
import { API_REQUEST_TIMEOUT, APIBaseClient, APIClientBindings } from '../../api-client';
import { Creds, TipRoute } from '../types';
import { RetryUtil, UtilBindings } from '../../util';
import { TokenHandler } from '../../util/sevices/token-handler.service';


@injectable({ tags: { [ContextTags.KEY]: TipBindings.REST_API }, scope: BindingScope.SINGLETON })
export class TipRestAPI {    
    constructor(
        @inject(TipBindings.CREDS) private creds: Creds,
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient,
        @inject(TipBindings.ROUTE) private route: TipRoute,
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
    ) {
        this.tokenHandler.setOptions({ url: this.route.AUTH, creds: this.creds, identifier: 'tip', ignoreSSL: true })
    }

    private async callAPI(method: string, url: string, data: (object | null)): Promise<MAPI> {
        const token = await this.tokenHandler.getToken()

        return this.retryUtil.retry(
            () => this.apiClient.callAPI({ method, url, data, headers: { authorization: `Bearer ${token}` }, requestTimeoutMS: API_REQUEST_TIMEOUT,ignoreSSL: true }), 
            { invokeErrorMode: 'wrapped', tag: 'TipRestAPI '+url, maxRetry: 1, waitingPeriodMS: [0,2000] });

    }
    createEntity(data: any): Promise<MAPI> {
        return this.callAPI('POST', `${this.route.ENTITY}/0`, data);
    }
    updateEntity(id: string, data: any): Promise<MAPI> {
        return this.callAPI('PUT', `${this.route.ENTITY}/${id}`, data);
    }
    deleteEntity(id: string): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.ENTITY}/${id}`, null);
    }
    getEntity(id: string): Promise<MAPI> {
        return this.callAPI('GET', `${this.route.ENTITY}/${id}`, null);
    }
    createVenue(data: any): Promise<MAPI> {
        return this.callAPI('POST', `${this.route.VENUE}/0`, data);
    }
    updateVenue(id: string, data: any): Promise<MAPI> {
        return this.callAPI('PUT', `${this.route.VENUE}/${id}`, data);
    }
    deleteVenue(id: string): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.VENUE}/${id}`, null);
    }
    getVenue(id: string): Promise<MAPI> {
        return this.callAPI('GET', `${this.route.VENUE}/${id}`, null);
    }
}


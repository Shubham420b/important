import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { TipBindings } from '../keys';
import { Request, RestBindings } from '@loopback/rest';
import axios from 'axios';
import { BaseLogger } from '../../../logging';
import { API_REQUEST_TIMEOUT, APIClient, APIClientBindings, TokenHandler } from '../..';
import { UtilBindings } from '../../util/keys';
import { Creds, TipRoute } from '../types';


@injectable({tags: {[ContextTags.KEY]: TipBindings.REST_API}, scope: BindingScope.SINGLETON})
export class TipRestAPI extends BaseLogger {
    token: string;
    certToken:string;
    constructor(
        @inject(TipBindings.CREDS) private creds: Creds,
        @inject(RestBindings.Http.REQUEST, {optional: true})
        protected req: Request,
        @inject(APIClientBindings.CLIENT) public apiClient: APIClient,
        @inject(TipBindings.ROUTE) public tipRoute: TipRoute,
        @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
    ) {
        super();
        if(!process.env.CGW_ENABLED || process.env.CGW_ENABLED !== 'true'){
            this.tokenHandler.setOptions({ url: this.tipRoute.AUTH, creds: this.creds, identifier: 'tip', ignoreSSL: true })
        }
    }
    /**/
    private async callAPI(method: string, url: string, data: (object | null)):Promise<MAPI> {
        const token = await this.tokenHandler.getToken()
        return this.apiClient.callAPI({method, url, data, headers: {authorization: `Bearer ${token}`}, requestTimeoutMS: 300 * 1000,ignoreSSL: true})
    }
    

    async runScript(macAddress: any, data: any) {
        try {
            let URL = this.tipRoute.DEVICE + '/' + macAddress + "/script";
            this.info(`runScript: for MAC Address : ${JSON.stringify(macAddress)} and the data is ${JSON.stringify(data)} `)
            return this.callAPI('POST', URL, data);
        } catch (e) {
            const ret: MAPI = {
                data: null,
                error: e,
            };
            return ret;
        }
    }
    async getToken() {
        const tipToken = await this.tokenHandler.getToken()
        return tipToken
    }
}


import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {TipBindings} from '../keys';
import {APIBaseClient, APIClientBindings} from '../../api-client';
import {Creds, TipRoute} from '../types';
import {SERVICE_TIMEOUT} from '../../../utils/error';
import {UtilBindings} from '../../util/keys';
import {TokenHandler} from '../../util/sevices/token-handler.service';
import {CGWBindings} from '../../cgw/keys';


@injectable({tags: {[ContextTags.KEY]: TipBindings.REST_API}, scope: BindingScope.SINGLETON})
export class TipRestAPI {
    constructor(
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient,
        @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(TipBindings.CREDS) private creds: Creds,
        @inject(TipBindings.ROUTE) private route: TipRoute,
    ) {
        if (!this.CGW_ENABLED) {
            this.tokenHandler.setOptions({ url: this.route.AUTH, creds: this.creds, identifier: 'tip', ignoreSSL: true })
        }


    }

    private async callAPI(method: string, url: string, data: (object | null), timeout?: number): Promise<MAPI> {
        const token = await this.tokenHandler.getToken();
        return this.apiClient.callAPI({method, url, data, headers: {authorization: `Bearer ${token}`}, requestTimeoutMS: timeout || SERVICE_TIMEOUT, ignoreSSL: true})
    }

    async createConfiguration(configuration: any, macAddress: string) {
        return this.callAPI('POST', `${this.route.DEVICE}/${macAddress}/configure`, configuration, 300000);
    }

    async deviceStatus(macAddress?: string) {
        return this.callAPI('GET', `${this.route.DEVICE}/${macAddress}/status`, null);
    }

    async getInfrastructureDetails(macAddress?: string) {
        return this.callAPI('GET', `${this.route.DEVICE}/${macAddress}`, null);
    }
}


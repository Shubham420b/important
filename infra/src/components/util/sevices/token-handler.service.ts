import { BaseLogger } from '../../../logging';
import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { UtilBindings } from '../keys';
import { RetryUtil } from './retry-util.service';
import { APIBaseClient } from '../../api-client/services/api-base-client.service';
import { APIClientBindings } from '../../api-client/keys';
import { API_REQUEST_TIMEOUT } from '../../api-client';
import { TokenResponse } from '../types';

@injectable({ tags: { [ContextTags.KEY]: UtilBindings.TOKEN_HANDLER }, scope: BindingScope.TRANSIENT })
export class TokenHandler extends BaseLogger {
    private accessToken: string | null = null;
    private accessTokenExpiry: number | null = null;
    private maxRetries = 3;
    private countAPICalled: number = 0;
    private config: { url: string; creds: any, identifier: string, access_token_key?: string, expires_in_key?: string, ignoreSSL?: boolean };
    constructor(
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject(APIClientBindings.BASE_CLIENT) private apiClient: APIBaseClient,
    ) {
        super({method: 'post', os: 'ubuntu', browser:'app' , identifier: 'TokenHandler'});
     }

    setOptions(options: { url: string; creds: any, identifier: string, access_token_key?: string, expires_in_key?: string, ignoreSSL?: boolean }) {
        this.config = {access_token_key: 'access_token', expires_in_key: 'expires_in',ignoreSSL: false, ...options};
        this.setURL(options.url);
        this.setIdentifier(options.identifier);
    }

    private async fetchToken(): Promise<TokenResponse | null> {
        const res = await this.retryUtil.retry(
            () => this.apiClient.callAPI({ method: 'post', url: this.config.url, data: this.config.creds, requestTimeoutMS: API_REQUEST_TIMEOUT,ignoreSSL: this.config.ignoreSSL }),
            { invokeErrorMode: 'wrapped', tag: 'TokenHandler '+this.config.url, maxRetry: this.maxRetries, waitingPeriodMS: [0,3000,3000],
            retryHandler: (res: any, numberOfTries?: number) => {
                this.countAPICalled++;
                if(res.data){
                    return true;
                }
                this.error(`Error fetching token (attempt ${numberOfTries}/${this.maxRetries}):`, res.error);
                return false;
            }

             });
        if(res.data){
            return res.data;
        }
        this.error(`Failed to get token after ${this.maxRetries} retries.`);

        // let retries = 0;
        // while (retries < this.maxRetries) {
        //     this.countAPICalled++;
        //     try {
        //         const response: AxiosResponse<TokenResponse> = await axios.post(
        //             this.config.url,
        //             this.config.creds,
        //             {httpsAgent: this.config.ignoreSSL ? httpsAgent : undefined}
        //         );
        //         this.debug(`Token fetched successfully, token api call counter: ${this.countAPICalled}`);
        //         return response.data;
        //     } catch (error) {
        //         retries++;
        //         this.error(`Error fetching token (attempt ${retries}/${this.maxRetries}):`, error);
        //         if (retries < this.maxRetries) {
        //             await new Promise(resolve => setTimeout(resolve, 3000));
        //         }
        //     }
        // }
        this.error(`Failed to get token after ${this.maxRetries} retries.`);
        return null;
    }

    private async refreshTokenIfNeeded(): Promise<string | null> {
        if (this.accessToken && this.accessTokenExpiry && Date.now() < this.accessTokenExpiry) {
            return this.accessToken;
        }
        const initialToken = await this.fetchToken();
        if (initialToken) {
            this.setToken(initialToken);
        } else {
            this.accessToken = null; // Invalidate current access token
            return null;
        }

        return this.accessToken;
    }

    private setToken(token: TokenResponse) {
        this.debug(`Setting token`);
        if(this.config.access_token_key as keyof TokenResponse in token) {
            this.accessToken = token[this.config.access_token_key as keyof TokenResponse] as string;
            this.debug(`Setting`,this.config.access_token_key);

        }
        if(this.config.expires_in_key as keyof TokenResponse in token) {
            this.accessTokenExpiry = Date.now() + (token[this.config.expires_in_key as keyof TokenResponse] as number) * 1000 - 60000; // 1 minute buffer
            this.debug(`Setting`,this.config.expires_in_key, ' Expiry:', this.accessTokenExpiry);
        }
    }

    getToken(): Promise<string | null> {
        return this.refreshTokenIfNeeded();
    }
}

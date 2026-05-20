import { BindingScope, ContextTags, injectable } from '@loopback/core';
import { AxiosRequestConfig } from 'axios';
import { APIClientBindings } from '../keys';
import {RequestOptions } from '../types';
import axios from 'axios';
import { BaseLogger } from '../../../logging';




  // Add a response interceptor
axios.interceptors.response.use(
    response => {
      // Any status code that falls within the range of 2xx cause this function to trigger
      // Do something with response data
      return response;
    },
    error => {
      if (axios.isAxiosError(error)) {
        if (error.response) {
            const { status, data } = error.response;

            let errorObj: any = {code: error.code,status}
          if(data?.error && typeof data?.error == 'object'){
            errorObj = {...errorObj,...data.error}
            return Promise.reject(errorObj);
          }
          if(data){
            errorObj = {...errorObj,response: {status, data}}
          }
          return Promise.reject(errorObj);
        } else if (error.request) {
          return Promise.reject({code: error.code, status: error.status || 500, message: error.message});
        } else {
          // Something else happened in setting up the request
          console.error('Error setting up request:', error.message);
        }
      } else {
        console.error('An unexpected error occurred:', error.message);
      }

      // Important: Re-throw the error so that individual `catch` blocks can still handle it
      return Promise.reject(error);
    }
  );

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: APIClientBindings.BASE_CLIENT },
})
export class APIBaseClient extends BaseLogger {
    private requestLock: Map<string, Promise<MAPI>> = new Map();
    constructor(){
        super({identifier:'api-base-client'})
    }
    callAPI(options: RequestOptions): Promise<MAPI> {
        return new Promise(async (resolve, _) => {
            var timeout;
            try {

                const apiReq: AxiosRequestConfig = {
                    method: options.method,
                    url: options.url,
                    headers: options.headers,
                    data: options?.data,

                };
                if (options?.requestTimeoutMS) {
                    const controller = new AbortController();
                    const { signal } = controller;
                    apiReq.signal = signal;;
                    timeout = setTimeout(() => {
                        this.debug(`API request aborted due to timeout ${options?.requestTimeoutMS}ms, method: ${options.method} | url: ${options.url}`)
                        controller.abort();
                    }, options?.requestTimeoutMS
                );
                }

                let res = await axios(apiReq);
                if (timeout) {
                    clearTimeout(timeout);
                }
                resolve({ data: res.data, error: null })
            } catch (e) {
                if (timeout) {
                    clearTimeout(timeout);
                }
                resolve({ data: null, error: e?.response ?? e })
            }
        })

    }
    axios(options: AxiosRequestConfig): Promise<any> {
        return axios(options);
    }
    /**
     * Makes API call with single flight pattern to prevent duplicate requests.
     *
     * @param options - API call options
     * @returns Promise with API response
     */
    invokeSingleFlight(options: RequestOptions): Promise<MAPI> {
        const lockKey = options.url +'-'+ (options?.headers?.authorization ?? '') +'-'+ (options?.headers?.['session-id'] ?? '');
        if (this.requestLock.has(lockKey)) {
            this.debug(`invokeSingleFlight: Found existing request for ${options.url}, returning cached promise`)
            return this.requestLock.get(lockKey)!;
        }
        const promise = this.callAPI(options);
        this.requestLock.set(lockKey, promise);
        promise.finally(() => {
            this.requestLock.delete(lockKey);
        });
        return promise;
    }
    getLockInfo(){
        return {
            tag: 'RequestLock',
            size: this.requestLock.size
        }
    }
}

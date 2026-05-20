/***
 * 
 * Controller class to access user activity
 * @file useractivity.controller.ts
 * @description To access user activity
 * @author Ajay Kumawat
 * @since 01 May 2023
 */
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    get,
    param, Request,
    response,
    RestBindings
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import { servicePathProperty, serviceVersionProperty } from '../../models';
import { APIBaseClient, APIClient, APIClientBindings } from '../../components';


export class SwaggerController extends BaseLogger {
    constructor(        
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient,
                
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW]} })
    @get('/shasta-api')
    @response(200, {
        description: 'GET Swagger api list',
        content: {
            'application/json': {
                schema: {

                },
            },
        },
    })
    async getSwagger(

    ) {
        try {
            let query = '?page=0&limit=20&sort=NAME&order=ASC'
            const res: MAPI = await this.apiClient.callAPI({method: 'GET', url:`${CONSTANT.SWAGGER.BASEPATH}${query}`, headers: {authorization: 'Bearer '+CONSTANT.SWAGGER.API_KEY}});

            if(res.error){
                this.error(`getSwagger: error: ${Util.stringifyError(res.error)}`)
                throw res.error
            }
            let regex = /(?<=\/)(.*)(?=\/)/
            let data = (res.data?.apis || []).filter((it:any) => it.name != 'Network Service')
            return data.map((it:any) => {
                let _it = JSON.parse(JSON.stringify(it))
                let surl = _it.properties ? (_it.properties.length ? _it.properties.filter((iit: any) => iit.type == 'Swagger') : []) : []
                if(!surl.length){
                    return it
                }
                
                surl = surl[0].url
                surl = surl.replace(CONSTANT.SWAGGER.BASEPATH, '')
                let nameId = surl.match(regex)
                _it.id = nameId && nameId.length ? nameId[0] : ''
                let _properties = _it.properties
                if(_properties.length > 1 && _properties[1].type == 'X-Version'){
                    _properties[1].value = process.env.SWAGGER_VERSION || _properties[1].value;
                }
                _it.properties = _properties;
                return _it
            })
        } catch (e) {
            this.error(`Error ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW]} })
    @get('/shasta-api/{service}')
    @response(200, {
        description: 'GET Swagger api list',
        content: {
            'application/json': {
                schema: {

                },
            },
        },
    })
    async getSwaggerJson(
        @param(servicePathProperty) service: string,
        @param(serviceVersionProperty) version: string

    ) {
        try {
            service = service ? service.trim() : service
            version =  version ? version.trim() : process.env.SWAGGER_VERSION || ''
          
            let suffix = ''
            if(service.toLowerCase() == 'billing-service'){
                suffix = '/billing'
            }else if(service.toLowerCase() == 'telemetry-service'){
                suffix = '/telemetry'
            }
            let query = `/${service}/${version}?resolved=false&flatten=false`
            const res: MAPI = await this.apiClient.callAPI({method: 'GET', url:`${CONSTANT.SWAGGER.BASEPATH}${query}`, headers: {authorization: 'Bearer '+CONSTANT.SWAGGER.API_KEY}});
            if(res.error){
                this.debug(`getSwagger: error: ${Util.stringifyError(res.error)}`)
                throw res.error
            }
            let data = res.data || {}
            data.servers = [{ "url": process.env.API_GATEWAY_URL+suffix,"description": Util.titleCaseMessage(process.env.NODE_ENV!)}]
            return data
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e);
        }
    }
 



}

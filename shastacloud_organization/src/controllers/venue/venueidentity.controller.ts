/***
 * 
 * Controller class for user
 * @file user.controller.ts
 * @description create, update, fetch and delete user.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    repository
} from '@loopback/repository';
import {
    del,
    get,
    param, post, Request, requestBody,
    Response,
    response,
    RestBindings,
    tags
} from '@loopback/rest';
import { venueIdPathProperty, offsetProperty, limitProperty, searchProperty, orderProperty, orderByIdentityProperty, orderByIdentityVenueProperty } from '../../models';
import { UserRepository } from '../../repositories';
import { OrgUtility } from '../../services';
import { BaseLogger } from '../../logging';
import { auth0UserIdMaxLength } from '../../constants';
import { AWSBindings,S3ClientHandler, KafkaBindings, KafkaProducerHandler } from '../../components';
import { ReaderDbDataSource } from '../../datasources';


@tags("APIs")
export class VenueIdentityController extends BaseLogger {
    constructor(
        @repository(UserRepository)
        public userRepository: UserRepository,
        @inject('datasources.reader_db') 
        private readerDataSource: ReaderDbDataSource,
        @inject(AWSBindings.S3_HANDLER)
        protected identityProfile: S3ClientHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject('services.org-utility') private orgutil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(RestBindings.Http.REQUEST) protected request: Request,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.MANAGE] } })//create:user
    @post('/venues/{id}/identity/{identityId}')
    @response(201, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        permissions: {
                        type: 'object',
                        additionalProperties: false,
                        properties: {
                            scan: {
                                type: 'integer',
                                default: 0,
                                enum:[0,1,4],
                            },
                            network: {
                                type: 'integer',
                                default: 0,
                                enum:[0,1,4],
                            },
                            infra: {
                                type: 'integer',
                                default: 0,
                                enum:[0,1,4],
                            },
                            profile: {
                                type: 'integer',
                                default: 0,
                                enum:[0,1,4],
                            },
                            device: {
                                type: 'integer',
                                default: 0,
                                enum:[0,1,4],
                            }
                        }
                    }
                    }
                }
            }
        },
    })
    async create(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'IdentityVenueRequest',
                        type: 'object',
                        additionalProperties: false,
                        properties: {
                            permissions: {
                            type: 'object',
                            additionalProperties: false,
                            properties: {
                                scan: {
                                    type: 'integer',
                                    default: 0,
                                    enum:[0,1,4],
                                },
                                network: {
                                    type: 'integer',
                                    default: 0,
                                    enum:[0,1,4],
                                },
                                infra: {
                                    type: 'integer',
                                    default: 0,
                                    enum:[0,1,4],
                                },
                                profile: {
                                    type: 'integer',
                                    default: 0,
                                    enum:[0,1,4],
                                },
                                device: {
                                    type: 'integer',
                                    default: 0,
                                    enum:[0,1,4],
                                }
                            }
                        }
                        }
                    }
                },
            },
        })
        data: any,
        @param({
            name: 'identityId',
            in: 'path',
            description:'userId',
            schema:{type:'string', maxLength:auth0UserIdMaxLength}
          }) identityId: string,
        @param(venueIdPathProperty) id: number,
    ): Promise<any | undefined> {
        const identId = this.currentUser.identityId as string;
        try{
            this.info(`Request Body = ${JSON.stringify(data)}`);
            if (!data) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            data.permissions = this.covertJSONtoArray(data.permissions || {permissions:{}})
            data.permissions = data.permissions || []
            if(this.currentUser.identityId == identityId){
                this.error(`${identityId} can not assign venue by itself`);
                Util.throwCustomError(
                    403, 
                    ErrorMessage.CANNOT_ASSIGNED_VENUE_ITSELF,
                    ErrorCode.CANNOT_ASSIGNED_VENUE_ITSELF
                )
            }
            let identity = await this.orgutil.verifyIdentityIdwithDetails(identityId);
            if (!identity) {
                this.error(`Invalid identity: ${identityId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            if(identity?.roleIds?.includes(1) ||
            identity?.roleIds?.includes(3) ||
            identity?.roleIds?.includes(5)){
                this.error(`RoleIds 1, 3, 5 can not assign venue permission to admin`);
                Util.throwCustomError(
                    403,ErrorMessage.CANNOT_ASSIGNED_VENUE_PERMISSION_TO_ADMIN,
                    ErrorCode.CANNOT_ASSIGNED_VENUE_PERMISSION_TO_ADMIN
                )
            }
            const res = await this.userRepository.execute(`
            select org_id from "Venue" where venue_id = ${id} and is_active = true
            `)
            if(!res?.length){
                this.error(`Venue ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            if(res[0].org_id != identity.orgId) {
                this.error(`Invalid venue assignment to identity`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.VENUE_INVALID_ASSIGNMENT,
                    ErrorCode.VENUE_INVALID_ASSIGNMENT
                )
            }
            //Insert the permissions
            let permissions = "'{}'"
            if(data.permissions?.length > 0){
                data.permissions = this.validatePermissions(data.permissions)
                permissions = `'{${data.permissions.map((it: string) => `"${it}"`).join(',')}}'`
            }
            let query = `
            insert into "IdentitywithOrgVenue"
                    (org_id, venue_id,identity_id,permissions)
                    values
                    (${identity.orgId}, ${id},'${identityId}',${permissions})
            ON CONFLICT (org_id,venue_id,identity_id) DO
            update set permissions = ${permissions}
            `

            await this.userRepository.execute(query)
            this.response.status(201)
            this.producer.send(KAFKA.TOPIC.SESSION,
                identId,
                [{value: JSON.stringify({
                    id: identId,
                    message: {
                        category: KAFKA.CATEGORY.ATTACH_VENUE_SESSION,
                        data: {
                            identityId: identityId,
                            venueId: id,
                            orgId: identity.orgId,
                            permissions: data.permissions
                        }
                    }
                })}])
            return data
        }catch(e){
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW] } })//create:user
    @get('/venues/{id}/identity/count')
    @response(200, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        all: {type: 'number'},
                        venuesOnly: {type: 'number'},
                        disabled: {type: 'number'}
                    }
                }
            }
        },
    })
    async getIdentitiesCount(
        @param(venueIdPathProperty) id: number,
        @param(searchProperty) search: string,
        @param({
            name: 'blockedStatus',
            in: 'query',
            description: 'Status type',
            schema: { type: 'boolean', enum: [false, true] },
        })
        blockedStatus: boolean,
        @param({
            name: 'roleIds',
            in: 'query',
            description: 'RoleIds must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        roleIds: string
        
    ): Promise<any | undefined> {
        const identId = this.currentUser.identityId as string;
        try{
            search = search ? search.trim() : ''
            
            const res = await this.readerDataSource.execute(`
            select org_id from "Venue" where venue_id = ${id} and is_active = true
            `)
            if(!res?.length){
                this.error(`Venue: ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            await this.orgutil.verifyParent(res[0]?.org_id);
            let whereQuery = ''
            let queryArr = [];
            if(search){
                queryArr.push(`(name ilike '%${search}%' or
                 exists(select * from "Role" where role_id = any(role_ids) and role ilike '%${search}%'))`)
            }
            if(blockedStatus !== undefined){
                queryArr.push(`blocked = ${blockedStatus}`)
            }
            if(roleIds !== undefined){
                const validRoleIds = Util.toArray(roleIds);
                if(validRoleIds.length){
                    queryArr.push(`role_ids && '{${validRoleIds.join(',')}}'`);
                }
            }

            

            if(queryArr.length){
                whereQuery = `where ${queryArr.join(' and ')}`
            }
            let query = `

with res as(select 
                    idn.identity_id,
                    idn.name,
                    idn.org_id,
                    bool_or(iro.all_venues) as all_venues,
                    idn.last_login,
                    idn.blocked,
                    array_agg(distinct iro.role_id) as role_ids,
                   
                  bool_or(case when iov.venue_id = ${id} and ARRAY_LENGTH(iov.permissions, 1) > 0 then true else false  end) p_level
            
      
            from "Identity" idn
                     join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                    on(idn.identity_id = iro.identity_id and iro.org_id = ${res[0]?.org_id} and is_active = true
                      
                      )
                   left join "IdentitywithOrgVenue" iov
                    on (idn.identity_id = iov.identity_id and iov.org_id = ${res[0]?.org_id}
                       )
                  
                where all_venues = true or (iov.org_id = ${res[0]?.org_id} and iov.venue_id = ${id})
                    group by idn.identity_id, iro.org_id
                )
                select 
                count(*)::integer as all,
                sum(case when p_level = true then 1 else 0 end)::integer as "venuesOnly",

                sum(case when blocked = true then 1 else 0 end)::integer as disabled
                    from res 
                    ${whereQuery}
            `
            const rescount: any =  await this.readerDataSource.execute(query) 
            return rescount.length ? rescount[0] : {
                "all": 0,
                "venuesOnly": 0,
                "disabled": 0
              }    
        }catch(e){
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW] } })//create:user
    @get('/venues/{id}/identity')
    @response(200, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        permissions: {type: 'array',
                        items: {
                            type: 'string',
                        }
                    }
                    }
                }
            }
        },
    })
    async getIdentities(
        @param(venueIdPathProperty) id: number,
        @param(searchProperty) search: string,
        @param({
            name: 'blockedStatus',
            in: 'query',
            description: 'Status type',
            schema: { type: 'boolean', enum: [false, true] },
        })
        blockedStatus: boolean,
        @param({
            name: 'roleIds',
            in: 'query',
            description: 'RoleIds must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        roleIds: string,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'viewType',
            schema: { type: 'string',default: 'All', enum:['All','VenueOnly','Disabled'], maxLength: 100 }
        })
        viewType: string,
        
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(orderProperty) order: string,
        @param(orderByIdentityVenueProperty) orderBy: string
    ): Promise<any | undefined> {
        const identId = this.currentUser.identityId as string;
        try{
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            search = search ? search.trim() : ''
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = orderByIdentityVenueProperty.schema.enum.includes(orderBy) ? orderBy : orderByIdentityProperty.schema.default
            viewType = viewType ? viewType : 'All';

            let orderKey = 'identity_id'
           //['userName', 'role','venue', 'status', 'permissionLevel', 'lastLogin', 'identityId']
            switch(orderBy){
                case 'userName':
                    orderKey = 'name'
                    break;
                case 'role':
                    orderKey = `(select array_agg(role) from "Role" where role_id = any(role_ids))`
                    break
                
                case 'status':
                    orderKey = 'blocked'
                    order = order == 'ASC' ? 'DESC' : 'ASC'
                    break
                case 'permissionLevel':
                    orderKey = 'p_level'
                    break;
                case 'lastLogin':
                    orderKey = 'last_login'
                    order = order == 'ASC' ? 'DESC' : 'ASC'
                    break
                default:
                    break

            }
            const res = await this.readerDataSource.execute(`
            select org_id from "Venue" where venue_id = ${id} and is_active = true
            `)
            if(!res?.length){
                this.error(`Venue: ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            await this.orgutil.verifyParent(res[0]?.org_id);
            let whereQuery = ''
            let queryArr = [];
            if(search){
                queryArr.push(`(name ilike '%${search}%' or
                 exists(select * from "Role" where role_id = any(role_ids) and role ilike '%${search}%'))`)
            }
            if(blockedStatus !== undefined){
                queryArr.push(`blocked = ${blockedStatus}`)
            }
            if(roleIds !== undefined){
                const validRoleIds = Util.toArray(roleIds);
                if(validRoleIds.length){
                    queryArr.push(`role_ids && '{${validRoleIds.join(',')}}'`);
                }
            }
            if(viewType == 'VenueOnly'){
                queryArr.push(`p_level = true`);
            }

            if(viewType == 'Disabled'){
                queryArr.push(`blocked = true`);
            }
            
            if(queryArr.length){
                whereQuery = `where ${queryArr.join(' and ')}`
            }
            let query = `

with res as(select 
                    idn.identity_id,
                    idn.name,
                    idn.org_id,
                    bool_or(iro.all_venues) as all_venues,
                    idn.last_login,
                    idn.blocked,
                    array_agg(distinct iro.role_id) as role_ids,
                   
                  bool_or(case when iov.venue_id = ${id} and ARRAY_LENGTH(iov.permissions, 1) > 0 then true else false  end) p_level
            
      
            from "Identity" idn
                     join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                    on(idn.identity_id = iro.identity_id and iro.org_id = ${res[0]?.org_id} and is_active = true
                      
                      )
                   left join "IdentitywithOrgVenue" iov
                    on (idn.identity_id = iov.identity_id and iov.org_id = ${res[0]?.org_id}
                       )
                  
                where all_venues = true or (iov.org_id = ${res[0]?.org_id} and iov.venue_id = ${id})
                    group by idn.identity_id, iro.org_id
                )
                select identity_id as "identityId",
                        name as "userName",
                        org_id as "orgId",
                        role_ids as "roleIds",
                        blocked,
                        p_level as "venueLevelPermission",
                        all_venues as "allVenues",
                        last_login as "lastLogin"
                    from res 
                    ${whereQuery}
                    order by ${orderKey} ${order}
                    limit ${limit}
                    offset ${offset}
            `
            //console.log(query)
            return await this.readerDataSource.execute(query)     
        }catch(e){
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.MANAGE] } })//create:user
    @del('/venues/{id}/identity/{identityId}')
    @response(204, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    
                }
            }
        },
    })
    async detachVenuefromIdentity(
        @param({
            name: 'identityId',
            in: 'path',
            description:'userId',
            schema:{type:'string', maxLength:auth0UserIdMaxLength}
          }) identityId: string,
        @param(venueIdPathProperty) id: number,
    ): Promise<void> {
        const identId = this.currentUser.identityId as string;
        try{
            
            let identity = await this.orgutil.verifyIdentityIdwithDetails(identityId);
            if (!identity) {
                this.error(`Invalid identity: ${identityId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            const res = await this.userRepository.execute(`
            select org_id from "Venue" where venue_id = ${id} and is_active = true
            `)
            if(!res?.length){
                this.error(`Venue with venue id: ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            if(res[0].org_id != identity.orgId) {
                this.error(`Invalid venue assignment to identity`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.VENUE_INVALID_ASSIGNMENT,
                    ErrorCode.VENUE_INVALID_ASSIGNMENT
                )
            }
            
            let delVenueQuery = `
            delete from "IdentitywithOrgVenue"
            where org_id = ${identity.orgId} and identity_id = '${identityId}' and venue_id = ${id}
        `
            await this.userRepository.execute(delVenueQuery)
            this.producer.send(KAFKA.TOPIC.SESSION,
                identId,
                [{value: JSON.stringify( {
                    id: identId,
                    message: {
                        category: KAFKA.CATEGORY.DETACH_VENUE_SESSION,
                        data: {
                            identityId: identityId,
                            venueId: id,
                            orgId: identity.orgId,
                        }
                    }
                })}])
            return
        }catch(e){
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW] } })//create:user
    @get('/venues/{id}/identity/{identityId}')
    @response(204, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    
                }
            }
        },
    })
    async getIdentitiInfo(
        @param({
            name: 'identityId',
            in: 'path',
            description:'userId',
            schema:{type:'string', maxLength:auth0UserIdMaxLength}
          }) identityId: string,
        @param(venueIdPathProperty) id: number,
    ): Promise<void> {
        const identId = this.currentUser.identityId as string;
        try{
            
            
            let identity = await this.orgutil.verifyIdentityIdwithDetails(identityId);
            if (!identity) {
                this.error(`Invalid identity: ${identityId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            const res = await this.readerDataSource.execute(`
            select org_id,name from "Venue" where venue_id = ${id} and is_active = true
            `)
            if(!res?.length){
                this.error(`Venue with venue id: ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            if(res[0].org_id != identity.orgId) {
                this.error(`Invalid venue assignment to identity`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.VENUE_INVALID_ASSIGNMENT,
                    ErrorCode.VENUE_INVALID_ASSIGNMENT
                )
            }
            let query = `

with res as(select 
                    idn.identity_id,
                    idn.name,
                    idn.org_id,
                    bool_or(iro.all_venues) as all_venues,
                    idn.last_login,
                    idn.blocked,
                    array_agg(iro.role_id) as role_ids
            
      
            from "Identity" idn
                     join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg")  iro
                    on(idn.identity_id = iro.identity_id and iro.org_id = ${res[0].org_id} and is_active = true
                       and idn.identity_id = '${identityId}'
                      
                      )
                    group by idn.identity_id, iro.org_id
            
                ),
                ven as (
                select identity_id, permissions,
                     case when ARRAY_LENGTH(iov.permissions, 1) > 0 then true else false  end p_level

                from "IdentitywithOrgVenue" iov
                    where identity_id = '${identityId}' and venue_id = ${id}
                )
                select res.identity_id as "identityId",
                        name as "userName",
                        org_id as "orgId",
                        role_ids as "roleIds",
                        blocked,
                        coalesce(permissions,'{}') as permissions,
                        coalesce(p_level,false) as "venueLevelPermission",
                        all_venues as "allVenues",
                        last_login as "lastLogin"
                    from res
                    left join (select * from ven) v
                    on res.identity_id = v.identity_id     
            `
            let venueQuery = `select array_agg(name) as venues from "IdentitywithOrgVenue" iov
            join "Venue" ven
            on(ven.venue_id = iov.venue_id)
            where identity_id = '${identityId}'
            `
            
            let [venue, response]: any  = await Promise.all([this.readerDataSource.execute(venueQuery), this.readerDataSource.execute(query)])
            if(!response.length){
                this.error(`Identity ${identityId} not found`);
                Util.throwCustomError(404,ErrorMessage.IDENTITY_NOT_FOUND, ErrorCode.IDENTITY_NOT_FOUND)
            }
            let result: any = response[0]
            result.venueName = result?.allVenues ? ['All Venues'] : venue[0]?.venues || []
            result.permissions = this.convertArrayToJSON(result.permissions)
            return result
        }catch(e){
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }

    }
    covertJSONtoArray = (json : any): string[] => {
        const available = ['scan','network','profile','device','infra']
        return available.reduce((acc: any, val: string) => {
            if(json.hasOwnProperty(val)){
                acc.push(json[val]+':'+val);
            }
            return acc
        },[])
    }
    convertArrayToJSON = (arr: any) => {
        return arr.reduce((acc: any, val: any) => {
            let sval = val.split(':')
            if(sval.length == 2){
                acc[sval[1]] = Math.max(acc[sval[1]] || 0, parseInt(sval[0]))
            }
            return acc
        },{})
    }
    validatePermissions = (permissions: string[]) => {
        if(!permissions || permissions.length === 0){
            return
        }
        const available = Util._objectWithProperties(PERMISSION, ['INFRA','SCAN','NETWORK','PROFILE','DEVICE'])
        permissions = Array.from(new Set(permissions))
        
        let count = 0
        let store: string[] = []
        Object.values(available)
        .map((p:any) => {
            const permission = permissions.filter(it => it.includes(':'+p.TAG))
            if(permission.length > 1) {
                Util.throwCustomError(
                    400, ErrorMessage.INVALID_PERMISSION,
                    ErrorCode.INVALID_PERMISSION
                )
            }else{
                count += permission.length
                store = store.concat(this.refinePermissions(permission, p.TAG))
            }
        })
        if(permissions.length != count){
            Util.throwCustomError(
                400, ErrorMessage.INVALID_PERMISSION,
                ErrorCode.INVALID_PERMISSION
            )
        }
        return store
    }

    refinePermissions = (list: string[], tag: string) => {
        if(!list || !list.length){
            return list
        }
        const store: string[] = []
        const len = list.length
        if(len == 1){
            if(list[0] == '4:'+tag){
                store.push('4:'+tag)
                store.push('1:'+tag)
            }else{
                store.push(list[0])
            }
        }
        return store
    }
}
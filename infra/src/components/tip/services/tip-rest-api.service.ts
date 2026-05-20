import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {TipBindings} from '../keys';
import {APIBaseClient, APIClientBindings} from '../../api-client';
import {Creds, TipRoute} from '../types';
import {EDGECORE_4125, EDGECORE_4125_28P, EDGECORE_4150, goldenConfiguration, switchGoldenConfiguration} from '../../../constants';
import {CATEGORY_SWITCH, CATEGORY_AP} from '../../../constants/string';
import {EError, EMessage, SERVICE_TIMEOUT} from '../../../utils/error';
import {RetryUtil, TokenHandler, UtilBindings} from '../../util';
import {BaseLogger} from '../../../logging';
import {FQDNResolver, MSPFQDNBindings} from '../../msp-fqdn';
import {CGWBindings} from '../../cgw/keys';
import {InfraModelCache} from '../../cache/services';
import {CacheBindings} from '../../cache/keys';
import {downlinkPortsOf, uplinkPortsOf, deriveInterfaceName} from '../../../models';


@injectable({tags: {[ContextTags.KEY]: TipBindings.REST_API}, scope: BindingScope.SINGLETON})
export class TipRestAPI extends BaseLogger {
    constructor(
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient,
        @inject(TipBindings.ROUTE) private route: TipRoute,
        @inject(TipBindings.CREDS) private creds: Creds,
        @inject(TipBindings.CERTCREDS) private credsCert: Creds,

        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
        @inject(UtilBindings.TOKEN_HANDLER) private certTokenHandler: TokenHandler,
        @inject(MSPFQDNBindings.FQDN_RESOLVER) private fqdnResolver: FQDNResolver,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({method: 'tip', identifier: 'tip-api'})
        if(!this.CGW_ENABLED){
            this.tokenHandler.setOptions({ url: this.route.AUTH, creds: this.creds, identifier: 'tip', ignoreSSL: true })
        }
        this.certTokenHandler.setOptions({ url: this.route.CERTAUTH, creds: this.credsCert, identifier: 'tip-cert' })
    }

    private async callAPI(method: string, url: string, data: (object | null), cert?: boolean, timeout?: number, ignoreSSL?: boolean): Promise<MAPI> {
        const token = cert ? await this.certTokenHandler.getToken() : await this.tokenHandler.getToken();
        return this.apiClient.callAPI({method, url, data, headers: {authorization: `Bearer ${token}`}, requestTimeoutMS: timeout || SERVICE_TIMEOUT, ignoreSSL: ignoreSSL ?? false})
    }

    deleteAccessPoint(macAddress: any): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.INVENTORY}/${macAddress}`, null, false, SERVICE_TIMEOUT, true);
    }

    deleteAccessPointGateway(macAddress: any): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.DEVICE}/${macAddress}`, null, false, SERVICE_TIMEOUT, true);
    }

    createAccessPoint(data: any): Promise<MAPI> {
        this.debug(
            `createAccessPoint: request body : ${JSON.stringify(data)}`
        );
        return this.retryUtil.retry(
            async() => {return await this.callAPI('POST', `${this.route.INVENTORY}/${data.serialNumber}`, {...data, deviceType: data.deviceType?.toLowerCase()}, false, SERVICE_TIMEOUT, true);},
            {
                waitingPeriodMS: 2000,
                maxRetry: 1,
                invokeErrorMode: 'wrapped',
                tag: 'createAccessPoint',
                retryHandler: async (response: MAPI) => {
                    try{
                        if(response.data){
                        this.debug(
                            `createAccessPoint: response : ${JSON.stringify(response.data)}`
                        );
                        return true;
                        }else if(response.error){
                            this.error(
                                `createAccessPoint: Error : `,response.error
                            );
                            let errorCode = Util.extractErrorCode(response.error);

                            let errorMessage = Util.extractErrorMessage(response.error).trim();
                            this.debug(
                                `createAccessPoint: Error : ${errorMessage}`
                            );
                            if(EMessage.includes(errorMessage)){
                                let infraTypePayload = {
                                    tipDeviceType : data.deviceType.toLowerCase(),
                                    infraCategory : data.infraCategory
                                }
                                this.debug(
                                    `createAccessPoint: Creating infraType Request : ${JSON.stringify(infraTypePayload)}`
                                );

                                let infraTypeRes = await this.createInfraType(infraTypePayload);
                                if(infraTypeRes.error){
                                    this.error(
                                        `createAccessPoint: infraType Error: infraTypeRes`, infraTypeRes.error
                                    );
                                }else{
                                    this.debug(
                                        `createAccessPoint: infraTypeRes : infraTypeRes`, infraTypeRes
                                    );
                                }

                                return false;
                            }


                            if (EError.includes(errorCode) && errorCode != 'ENOTFOUND') {
                                console.error(`[mac_address:${data.serialNumber}]: Error (${errorCode}) for createAccessPoint. will retry...`,  response.error);
                                return false;
                            }
                        }
                        return true;
                    }catch(e){
                        return false;
                    }

                }
            }
        )
    }
    updateVenue(id: string, data: any): Promise<MAPI> {
        return this.callAPI('PUT', `${this.route.VENUE}/${id}`, data);
    }
    runRTTY(macAddress: any, orgId?: number): Promise<MAPI> {
        const data = {
            "server":this.fqdnResolver.resolveUrl('RTTY_URL',orgId),
            "serialNumber":macAddress,
            "port":this.fqdnResolver.resolveUrl('RTTY_PORT',orgId)
        }

        return this.callAPI('GET', `${this.route.DEVICE}/${macAddress}/rtty`, data, false, SERVICE_TIMEOUT, true);

    }

    runScript(macAddress: any, data: any): Promise<MAPI> {
        return this.callAPI('POST', `${this.route.DEVICE}/${macAddress}/script`, data, false, 180000, true);
    }

    buildEthernet(modelData: any): any {
        var ethernet = [] as any;

        if (modelData.tipDeviceType == EDGECORE_4125 || modelData.tipDeviceType == EDGECORE_4150 || modelData.tipDeviceType == EDGECORE_4125_28P) {

            for (const port of downlinkPortsOf(modelData)) {
                ethernet.push({
                    "select-ports": [deriveInterfaceName(port.portNumber)],
                    "duplex": "full",
                    "enabled": true,
                    "speed": port.speed,
                    "poe": {
                        "admin-mode": true,
                    }
                });
            }

            for (const port of uplinkPortsOf(modelData)) {
                ethernet.push({
                    "select-ports": [deriveInterfaceName(port.portNumber)],
                    "duplex": "full",
                    "enabled": true,
                    "speed": port.speed,
                });
            }
        } else {
            let localEth = [] as any;
            for (let i = 0; i < modelData.downlinkPort; i++) {
                localEth.push(`Ethernet${i}`);
            }

            let ethObj = {
                "select-ports": localEth,
                "duplex": "full",
                "enabled": true,
                "speed": 1000,
                "poe": {
                    "admin-mode": true,
                }
            }

            ethernet.push(ethObj);
        }

        return ethernet;

    }

    async createAccessPointGateway(data:any): Promise<MAPI> {
        const modelData = await this.infraModelCache.getModelFromTipDeviceType(data.deviceType);
        let goldenInfrastructureConfiguration: any;

        if (modelData?.category == CATEGORY_SWITCH) {
            goldenInfrastructureConfiguration = JSON.parse(JSON.stringify(switchGoldenConfiguration));
            const ports = this.buildEthernet(modelData);
            goldenInfrastructureConfiguration.ethernet = ports;
        }

        if (modelData?.category == CATEGORY_AP) {
            goldenInfrastructureConfiguration = JSON.parse(JSON.stringify(goldenConfiguration));
        }

        let payload = {
            serialNumber: data.serialNumber,
            configuration: goldenInfrastructureConfiguration,
            deviceType: data.deviceType.toLowerCase()
        };

        this.debug(
            `createAccessPointGateway: request body : ${JSON.stringify(payload)}`
        );

        return await this.retryUtil.retry(
            async() => {return await this.callAPI('POST', `${this.route.DEVICE}/${data.serialNumber}`, payload, false, SERVICE_TIMEOUT, true);},
            {
                waitingPeriodMS: 2000,
                maxRetry: 1,
                invokeErrorMode: 'wrapped',
                tag: 'createAccessPointGateway',
                retryHandler: async (response: MAPI) => {
                    try{
                        if(response.data){
                        this.debug(
                            `createAccessPointGateway: response : ${JSON.stringify(response.data)}`
                        );
                        return true;
                        }else if(response.error){
                            this.error(
                                `createAccessPointGateway: Error : `,response.error
                            );
                            let errorCode = Util.extractErrorCode(response.error);
                            if (EError.includes(errorCode) && errorCode != 'ENOTFOUND') {
                                this.error(`[mac_address:${data.serialNumber}]: Error (${errorCode}) for createAccessPointGateway. will retry... Error:`,  response.error);
                                return false;
                            }
                        }
                        return true;
                    }catch(e){
                        return false;
                    }

                }
            }
        )

    }
    async updateAccessPointGateway(data:any): Promise<MAPI> {
        const modelData = await this.infraModelCache.getModelFromTipDeviceType(data.deviceType);
        let goldenInfrastructureConfiguration: any = JSON.parse(JSON.stringify(switchGoldenConfiguration));

        if (modelData?.category == CATEGORY_SWITCH) {
            const ports = this.buildEthernet(modelData);
            goldenInfrastructureConfiguration.ethernet = ports;
        }

        let payload = {
            serialNumber: data.serialNumber,
            configuration: goldenInfrastructureConfiguration,
            deviceType: data.deviceType.toLowerCase()
        };

        this.debug(
            `updateAccessPointGateway: request body : ${JSON.stringify(payload)}`
        );

        return await this.retryUtil.retry(
            async() => {return await this.callAPI('PUT', `${this.route.DEVICE}/${data.serialNumber}`, payload, false, SERVICE_TIMEOUT, true);},
            {
                waitingPeriodMS: 0,
                maxRetry: 1,
                invokeErrorMode: 'wrapped',
                tag: 'updateAccessPointGateway',
                retryHandler: async (response: MAPI) => {
                    try{
                        if(response.data){
                        this.debug(
                            `updateAccessPointGateway: response : ${JSON.stringify(response.data)}`
                        );
                        return true;
                        }else if(response.error){
                            this.error(
                                `updateAccessPointGateway: Error : `, response.error
                            );
                            let errorCode = Util.extractErrorCode(response.error);
                            if (EError.includes(errorCode) && errorCode != 'ENOTFOUND') {
                                this.error(`[mac_address:${data.serialNumber}]: Error (${errorCode}) for updateAccessPointGateway. will retry... Error:`,  response.error);
                                return false;
                            }
                        }
                        return true;
                    }catch(e){
                        return false;
                    }

                }
            }
        )

    }

    async updateAccessPoint(data: any): Promise<MAPI> {

        this.debug(
            `updateAccessPoint: request body : ${JSON.stringify(data)}`
        );

        return await this.retryUtil.retry(
            async() => {return await this.callAPI('PUT', `${this.route.INVENTORY}/${data.serialNumber}`, {...data, deviceType: data.deviceType?.toLowerCase()}, false, SERVICE_TIMEOUT, true);},
            {
                waitingPeriodMS: 0,
                maxRetry: 1,
                invokeErrorMode: 'wrapped',
                tag: 'updateAccessPoint',
                retryHandler: async (response: MAPI) => {
                    try{
                        if(response.data){
                        this.debug(
                            `updateAccessPoint: response : ${JSON.stringify(response.data)}`
                        );
                        return true;
                        }else if(response.error){
                            this.error(
                                `updateAccessPoint: Error : `, response.error
                            );
                            let errorCode = Util.extractErrorCode(response.error);

                            let errorMessage = Util.extractErrorMessage(response.error).trim();

                            if(EMessage.includes(errorMessage)){
                                let infraTypePayload = {
                                    tipDeviceType : data.deviceType.toLowerCase(),
                                    infraCategory : data.infraCategory
                                }
                                this.debug(
                                    `updateAccessPoint: Creating infraType Request : ${JSON.stringify(infraTypePayload)}`
                                );

                                let infraTypeRes = await this.createInfraType(infraTypePayload);
                                if(infraTypeRes.error){
                                    this.error(
                                        `updateAccessPoint: infraType Error: infraTypeRes`, infraTypeRes.error
                                    );
                                }else{
                                    this.debug(
                                        `updateAccessPoint: infraTypeRes : infraTypeRes`, infraTypeRes
                                    );
                                }

                                return false;
                            }

                            if (EError.includes(errorCode) && errorCode != 'ENOTFOUND') {
                                console.error(`[mac_address:${data.serialNumber}]: Error (${errorCode}) for updateAccessPoint. will retry...`,  response.error);
                                return false;
                            }
                        }
                        return true;
                    }catch(e){
                        return false;
                    }

                }
            }
        )
    }

    getAnAccessPointGateway(macAddress: any): Promise<MAPI> {
        return this.callAPI('GET', `${this.route.DEVICE}/${macAddress}`, null, false, SERVICE_TIMEOUT, true);
    }

    async createConfiguration(configuration: any, macAddress: string) {
        return this.callAPI('POST', `${this.route.DEVICE}/${macAddress}/configure`,configuration, false, 300000);
    }
    createInfraType(infraType: any): Promise<MAPI> {
        let data = {
            "deviceType": infraType.tipDeviceType,
            "deviceSubtype": infraType.infraCategory == 1 ? "AP" : "SWITCH",
            "uri": infraType?.uri ? infraType.uri : "",
            "release": infraType?.release ? infraType.release : "",
        }

        return this.callAPI('POST', `${this.route.DEVICEMODEL}/${infraType.tipDeviceType}`, data, false, SERVICE_TIMEOUT, true);
    }

    deleteInfraType(infraType: any): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.DEVICEMODEL}/${infraType}`, {}, false, SERVICE_TIMEOUT, true);
    }

    deviceStatus(macAddress?: string): Promise<MAPI> {
        return this.callAPI('GET', `${this.route.DEVICE}/${macAddress}/status`, null, false, SERVICE_TIMEOUT, true);
    }

    cmdExecute(endpoint: string, data: any): Promise<MAPI> {
        return this.callAPI('POST', `${this.route.GATEWAY}${endpoint}`, data, false, SERVICE_TIMEOUT, true);
    }

    deleteVenue(id: string): Promise<MAPI> {
        return this.callAPI('DELETE', `${this.route.VENUE}/${id}`, null, false, SERVICE_TIMEOUT, true);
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
    getVenue(id: string): Promise<MAPI> {
        return this.callAPI('GET', `${this.route.VENUE}/${id}`, null);
    }
    createVenue(data: any): Promise<MAPI> {
        return this.callAPI('POST', `${this.route.VENUE}/0`, data);
    }
    getInventory(id?: string): Promise<MAPI> {
        if(id){
            return this.callAPI('GET', `${this.route.INVENTORY}/${id}`, null ,false, 60000);
        }
        return this.callAPI('GET', `${this.route.INVENTORY}?limit=5000&offset=0&orderBy=serialNumber:a`, null ,false, 60000);
    }

}


import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {TipBindings} from '../keys';
import {APIClient, APIClientBindings} from '../../api-client';
import {Creds, TipRoute} from '../types';
import {SERVICE_TIMEOUT} from '../../../utils/error';
import {CacheBindings, OrgCache} from '../../cache';
import {MSPFQDNBindings, FQDNResolver} from '../../msp-fqdn';
import {UtilBindings} from '../../util';
import {TokenHandler} from '../../util/services/token-handler.service';
import {CGWBindings} from '../../cgw/keys';

@injectable({tags: {[ContextTags.KEY]: TipBindings.REST_API}, scope: BindingScope.SINGLETON})
export class TipRestAPI {
  constructor(
    @inject(APIClientBindings.CLIENT) public apiClient: APIClient,
    @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
    @inject(TipBindings.ROUTE) private route: TipRoute,
    @inject(TipBindings.CREDS) private creds: Creds,
    @inject(MSPFQDNBindings.FQDN_RESOLVER) private fqdnResolver: FQDNResolver,
    @inject(CacheBindings.ORG_CACHE) public orgCache: OrgCache,
    @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,

  ) {
    if (!this.CGW_ENABLED) {
      this.tokenHandler.setOptions({url: this.route.AUTH, creds: this.creds, identifier: 'tip', ignoreSSL: true})
    }
  }

  private async callAPI(method: string, url: string, data: (object | null)): Promise<MAPI> {
    const token = await this.tokenHandler.getToken()
    return this.apiClient.callAPI({method, url, data, headers: {authorization: `Bearer ${token}`}, requestTimeoutMS: SERVICE_TIMEOUT, ignoreSSL: true})
  }

  async getApConfiguration(macAddress: any) {
    const scriptBody = {
      serialNumber: macAddress,
      type: "script",
      scriptId: "b37a5087-5351-47e3-9807-2b518bc8775a",
      timeout: 30,
      when: 0
    }
    const URL = this.route.DEVICE + '/' + macAddress + "/script";
    return this.callAPI("POST", URL, scriptBody);
  }


  async getASB_URL(serialNumber: any, orgId: number) {
    const topMspId: any = await this.orgCache.get(orgId!);
    let server = this.fqdnResolver.resolveUrl('ASB_SERVER', topMspId?.topMspId);
    let port = this.fqdnResolver.resolveUrl('ASB_PORT', topMspId?.topMspId);
    const scriptBody = {
      "serialNumber": serialNumber,
      "deferred": true,
      "type": "diagnostic",
      "timeout": 30,
      "when": 0,
      "server": server,
      "port": parseInt(port)
    }
    console.log(`scriptBody: ${JSON.stringify(scriptBody)}`);
    const URL = this.route.DEVICE + '/' + serialNumber + "/script";
    const res = await this.callAPI("POST", URL, scriptBody);
    if (res.error) {
      throw res.error
    }
    const uuid = res.data.UUID; //https://gw-dev.shastacloud.com:16002/api/v1/file/fa2a8e40-0c3e-4d3c-b0ee-3a894d937e05?serialNumber=98192cf9c1e2
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    const downLoadURL: string = process.env.TIP_GATEWAY_URL + "/file/" + uuid + "?serialNumber=" + serialNumber
    let token = await this.tokenHandler.getToken()
    return {data: {downLoadURL: downLoadURL, serialNumber: serialNumber, token: token}, error: null}
  }
}


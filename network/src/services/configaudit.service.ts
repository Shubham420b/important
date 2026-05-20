import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {InfrastructureRepository} from "../repositories";
import {Request, RestBindings} from "@loopback/rest";
import {BaseLogger} from "../logging";
import {TipBindings, TipRestAPI} from '../components';

type DiffResult = {
  key: string;
  valueA: any;
  valueB: any;
};
@injectable({scope: BindingScope.TRANSIENT})
export class ConfigAuditService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject(RestBindings.Http.REQUEST, {optional: true})
    protected req: Request
  ) {
    super({
      method: req?.method || "configAuditService",
      identifier: `user:${(req?.headers?.user as any)?.sub || "configAuditService"}`,
      url: req?.url || "URL//",
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    });
  }

  diffArray(objA: any, objB: any): DiffResult[] {
    let result: DiffResult[] = [];
    if (
      !Array.isArray(objA) ||
      !Array.isArray(objB) ||
      objA.length !== objB.length
    ) {
      return [{key: "", valueA: objA, valueB: objB}];
    }
    let visited = new Array(objB.length).fill(false);
    for (let key in objA) {
      let res: DiffResult[] = [];
      let valueA = objA[key];
      for (let keyB in objB) {
        if (!visited[keyB]) {
          res = this.compareObjects(valueA, objB[keyB]);
          if (!res.length) {
            visited[keyB] = true;
            break;
          }
        }
      }
      if (res.length) {
        result = result.concat(
          res.map((it: DiffResult) => {
            it.key = it.key ? key + "." + it.key : key;
            return it;
          })
        );
      }
    }

    return result;
  }
  compareObjects(objA: any, objB: any): DiffResult[] {
    let result: DiffResult[] = [];
    if (objA == null || objB == null) {
      if (objA == null && objB == null) {
        return [];
      }
      return [{key: "", valueA: objA, valueB: objB}];
    }
    if (typeof objA == "object" && typeof objB == "object") {
      if (Array.isArray(objA) && Array.isArray(objB)) {
        return this.diffArray(objA, objB);
      } else if (!Array.isArray(objA) && !Array.isArray(objB)) {
        let keysA = Object.keys(objA);
        let keysB = Object.keys(objB);
        let iterateObject = keysA.length > keysB.length ? objA : objB;
        for (let key in iterateObject) {
          let res: DiffResult[] = this.compareObjects(objA[key], objB[key]);
          if (res.length) {
            result = result.concat(
              res.map((it: DiffResult) => {
                it.key = it.key ? key + "." + it.key : key;
                return it;
              })
            );
          }
        }
        return result;
      } else {
        return [{key: "", valueA: objA, valueB: objB}];
      }
    } else if (objA === objB) {
      return [];
    }
    return [{key: "", valueA: objA, valueB: objB}];
  }

  async compareGatewayConfig(macAddress: string, dbConfig: any) {
    try {
      // this.info(
      //   ` windows others ConfigAudit Service /compareGatewayConfig -- user:unknown macAddress : ${macAddress} DB Config : ${JSON.stringify(
      //     dbConfig
      //   )}`
      // );
      const configResponse = await this.tipService.getInfrastructureDetails(
        macAddress
      );
      if (configResponse.error) {
        this.error(`/compareGatewayConfig -- user:unknown macAddress : ${macAddress} error:`, configResponse.error);
        Util.throwTipGTWError(configResponse.error);

      }



      if (configResponse.data.configuration) {
        const config = configResponse.data.configuration;
        delete config.uuid;
        delete dbConfig.uuid;
        const differences = this.compareObjects(config, dbConfig);
        // this.info(
        //   `/compareGatewayConfig -- user:unknown macAddress : ${macAddress}  Controller Config : ${JSON.stringify(
        //     config
        //   )}`
        // );
        if (differences?.length > 0) {
          this.info(
            `/compareGatewayConfig -- user:unknown macAddress : ${macAddress}  Differences : ${JSON.stringify(
              differences
            )}`
          );
        }
        return differences;
      } else {
        this.error(`Error fetching Configuration`);
        Util.throwCustomError(
          400,
          ErrorMessage.TIP_GTW_DOWN,
          ErrorCode.TIP_GTW_DOWN
        );
      }
    } catch (e) {
      Util.throwInternalError(e);
    }
  }
}

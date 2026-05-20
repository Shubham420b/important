import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {BaseLogger} from '../../../logging/base-logger';
import {InfrastructureRepository} from '../../../repositories/infrastructure.repository';
import {TipBindings, TipRestAPI} from '../../tip';
import {UtilBindings} from '../keys';

type DiffResult = {
  key: string;
  valueA: any;
  valueB: any;
};
@injectable({tags: { [ContextTags.KEY]: UtilBindings.CONFIGAUDIT_UTIL }, scope: BindingScope.SINGLETON})
export class ConfigAuditUtil extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
  ) {
    super({
      identifier: "configAuditUtil"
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

  async compareGatewayConfig(macAddress: string, dbConfig: any, logPrefix: string = '') {
    try {
      const configResponse = await this.tipService.getAnAccessPointGateway(macAddress);
      if (configResponse.error) {
        this.errorWithPrefix(logPrefix,`compareGatewayConfig -- [macAddress: ${macAddress}] Error: `,configResponse.error);
        Util.throwTipGTWError(configResponse.error);
    }



      if (configResponse.data.configuration) {
        const config = configResponse.data.configuration;
        delete config.uuid;
        delete dbConfig.uuid;
        const differences = this.compareObjects(config, dbConfig);

        if (differences?.length > 0) {
          this.infoWithPrefix(logPrefix,`compareGatewayConfig -- [macAddress: ${macAddress}] Differences : ${JSON.stringify(differences)}`);
        }
        return differences;
      } else {
        this.errorWithPrefix(logPrefix,`compareGatewayConfig -- [macAddress: ${macAddress}] Error: `);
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

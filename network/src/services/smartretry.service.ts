import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import moment from "moment";
import {
  FailedOperationRepository,
  InfrastructureRepository,
} from "../repositories";
import {BaseLogger} from '../logging';
import {Request, RestBindings} from '@loopback/rest';
import {CloudEventService} from './cloudevent.service';
import {LAMBDA_CONFIGAUDIT, LAMBDA_SMARTRETRY} from '../constants';
const {PromisePool} = require("@supercharge/promise-pool");

@injectable({scope: BindingScope.TRANSIENT})
export class SmartRetryService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject(RestBindings.Http.REQUEST, {optional: true})
    protected req: Request,
  ) {
    super({
      method: req?.method || 'SmartRetryService',
      identifier: `user:${(req?.headers?.user as any)?.sub || 'SmartRetryService'}`,
      url: req?.url || 'URL//',
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    })
  }

  async addFailedOperation(orgId: number, infraData: any, opt: string, configDifference: any, lastDate: any = new Date(), identId: any, eventType: string) {
    try {

      let diff: any = []//configDifference ? JSON.stringify(configDifference) : JSON.stringify([])
      this.info(
        `/addFailedOperation -- user:${identId} Given Data:
          ConfigurDifference ${JSON.stringify(configDifference)}
          orgId : ${orgId}
          infraData : ${JSON.stringify(infraData)}
          Operation : ${opt} `
      );
      let query = `
      insert into "Failed Operation"
      (next_retry_time,
       operation,
       mac_address,
       org_id,
       infra_item_id,
       updated_at,
       created_at,
      config_differences)
       values('${moment(new Date()).add(30, "minutes").format()}','${opt}','${infraData.macAddress}',${orgId}, ${infraData.infraItemId},'${moment(lastDate).format()}','${moment(lastDate).format()}','${JSON.stringify(diff)}')

           ON CONFLICT (mac_address) DO
              UPDATE SET next_retry_time = '${moment(new Date()).add(30, "minutes").format()}',
                operation = '${opt}',
                infra_item_id = ${infraData.infraItemId},
                org_id = ${orgId},
                updated_at = '${moment(lastDate).format()}',
                config_differences = '${JSON.stringify(diff)}'
              where "Failed Operation".mac_address = '${infraData.macAddress}'
              RETURNING *

      `
      const res = await this.failedOperationRepository.execute(
        query
      )

      if(identId != LAMBDA_CONFIGAUDIT){
        this.cloudEvent.createCloudEvent(infraData, identId, opt, eventType);
      }

    } catch (error) {
      this.error(
        `/addFailedOperation -- user:${identId} Error: ${JSON.stringify(
          error
        )}`
      );
    }
  }

  async removeFailedOperation(orgId: number, infraData: any, lastDate: any = new Date(), identId: any, eventType: string) {
    try {
      const fetchData: any = await this.failedOperationRepository.findOne({
        where: {
          orgId: orgId,
          infraItemId: infraData.infraItemId,
          macAddress: infraData.macAddress,
        },
      });

      this.info(
        `/removeFailedOperation -- user:${identId} Fetched Data: ${JSON.stringify(
          fetchData
        )}`
      );

      if (fetchData) {
        if (fetchData.updatedAt < lastDate) {
          const res = await this.failedOperationRepository.deleteById(fetchData.failedOperationId);
          this.info(
            `/removeFailedOperation -- user:${identId} Delete Response : ${JSON.stringify(
              res
            )}`
          );
        } else {
          const res = await this.failedOperationRepository.updateById(
            fetchData.failedOperationId,
            {
              nextRetryTime: moment(new Date()).add(30, "minutes"),
            }
          );
          this.info(
            `/removeFailedOperation -- user:${identId} Update Response : ${JSON.stringify(
              res
            )}`
          );
        }
      }

      if(identId != LAMBDA_SMARTRETRY){
        this.cloudEvent.createCloudEvent(infraData,identId, infraData.operation ,eventType);
      }else{

        if(fetchData.operation == "Mismatch"){
          this.cloudEvent.createCloudEvent(infraData,identId, infraData.operation, "Configuration Mismatch Success");
        }else{
          this.cloudEvent.createCloudEvent(infraData,identId, infraData.operation, "Configuration Retry Success");
        }
      }


    } catch (error) {
      this.error(
        `/removeFailedOperation -- user:${identId} Error: ${JSON.stringify(
          error
        )}`
      );
    }
  }
}

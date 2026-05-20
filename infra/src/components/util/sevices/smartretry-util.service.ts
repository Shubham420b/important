import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import moment from "moment";
import {BaseLogger} from '../../../logging';
import {CloudEventUtil} from './cloudevent-util.service';
import {UtilBindings} from '../keys';
import {LAMBDA_CONFIGAUDIT, LAMBDA_SMARTRETRY} from '../../../constants/constant';
import {InfrastructureRepository} from '../../../repositories/infrastructure.repository';
import {FailedOperationRepository} from '../../../repositories/failed-operation.repository';

@injectable({ tags: { [ContextTags.KEY]: UtilBindings.SMARTRETRY_UTIL }, scope: BindingScope.SINGLETON })
export class SmartRetryUtil extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject(UtilBindings.CLOUD_EVENT_UTIL)
    private cloudEvent: CloudEventUtil,

  ) {
    super({identifier: 'SmartRetryUtil'})
  }

  async addFailedOperation(orgId: number, infraData: any, opt: string, configDifference: any, lastDate: any = new Date(), identId: any, eventType: string, logPrefix: string = '') {
    try {

      let diff: any = []//configDifference ? JSON.stringify(configDifference) : JSON.stringify([])
      this.infoWithPrefix(logPrefix,`addFailedOperation -- [identityId: ${identId}] Given Data: ConfigurDifference ${JSON.stringify(configDifference)} orgId : ${orgId} infraData : ${JSON.stringify(infraData)} Operation : ${opt}, lastDate: ${lastDate} `);
      const nextRetryTime = moment().utc().add(30, "minutes").format();
      const formattedLastDate = moment(lastDate).format();
      const diffStr = JSON.stringify(diff);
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
       values($1, $2, $3, $4, $5, $6, $6, $7)

           ON CONFLICT (mac_address) DO
              UPDATE SET next_retry_time = $1,
                operation = $2,
                infra_item_id = $5,
                org_id = $4,
                updated_at = $6,
                config_differences = $7
              where "Failed Operation".mac_address = $3
              RETURNING *

      `
      const res = await this.failedOperationRepository.execute(
        query,
        [nextRetryTime, opt, infraData.macAddress, orgId, infraData.infraItemId, formattedLastDate, diffStr]
      )

      if(identId != LAMBDA_CONFIGAUDIT){
        this.cloudEvent.createCloudEvent(infraData, identId, opt, eventType);
      }

    } catch (error) {
      this.errorWithPrefix(logPrefix,`addFailedOperation -- [identityId: ${identId}] Error: `,error);
    }
  }

  async removeFailedOperation(orgId: number, infraData: any, lastDate: any = new Date(), identId: any, eventType: string, logPrefix: string = '') {
    try {
      const fetchData: any = await this.failedOperationRepository.findOne({
        where: {
          orgId: orgId,
          infraItemId: infraData.infraItemId,
          macAddress: infraData.macAddress,
        },
      });

      this.infoWithPrefix(logPrefix,`removeFailedOperation -- [identityId: ${identId}] Fetched Data: ${JSON.stringify(fetchData)}`);

      if (fetchData) {
        if (fetchData.updatedAt < lastDate) {
          await this.failedOperationRepository.deleteById(fetchData.failedOperationId);
          this.infoWithPrefix(logPrefix,`removeFailedOperation -- [identityId: ${identId}] Deleted`);
        } else {
          await this.failedOperationRepository.updateById(
            fetchData.failedOperationId,
            {
              nextRetryTime: moment(new Date()).add(30, "minutes"),
            }
          );
          this.infoWithPrefix(logPrefix,`removeFailedOperation -- [identityId: ${identId}] Updated`);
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
      this.errorWithPrefix(logPrefix,`removeFailedOperation -- [identityId: ${identId}] Error: `,error);
    }
  }
}

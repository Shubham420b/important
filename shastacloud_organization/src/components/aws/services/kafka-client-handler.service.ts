
import { Application, ApplicationMetadata, BindingScope, ContextTags, CoreBindings, inject, injectable, MetadataInspector } from "@loopback/core";
import { GetBootstrapBrokersCommand, KafkaClient } from "@aws-sdk/client-kafka";
import { AWSBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { getKafkaMetadata, KafkaBindings } from "../../kafka";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: AWSBindings.KAFKA_HANDLER },
})
/**
 * Handles Kafka client operations.
 *
 * @class KafkaClientHandler
 * @extends {BaseLogger}
 */
export class KafkaClientHandler extends BaseLogger {
    constructor(
        @inject(CoreBindings.APPLICATION_INSTANCE) private app: Application,
        @inject(AWSBindings.KAFKA_CLIENT) private kafkaClient: KafkaClient,

    ) {
        super({ method: 'kafkaclient', identifier: 'KafkaClient', log_level: 'info' })
    }

    /**
     * Loads the bootstrap brokers for KafkaJS.
     * If the `KAFKA_TYPE` environment variable is set to 'kafka', it aborts the bootstrap broker loading process and use the non msk.
     *
     * @returns {Promise<string | null>} A promise that resolves with the bootstrap broker string (if available) or null.
     * @memberof KafkaClientHandler
     */
    
    loadBootstrapBrokers(): Promise<string | null> {
        
        return new Promise(async (resolve, reject) => {
            try {
                const config = getKafkaMetadata();
                if(!config){
                    reject(new Error(`No Kafka configuration found`))
                }
                const appMetadata: ApplicationMetadata = this.app.getSync(CoreBindings.APPLICATION_METADATA)
                
                if (process.env.KAFKA_TYPE == 'kafka') {
                    this.debug('KAFKA_TYPE is kafka hence aborting load bootstrap broker')
                    this.app.configure(KafkaBindings.KAFKA).to({
                        ...config,
                        clientId: appMetadata.name,
                        brokers: (process.env.KAFKA || "").split(','),
                    })
                    return resolve(null);
                }
                const command = new GetBootstrapBrokersCommand({ ClusterArn: process.env.MSK_CLUSTER_ARN });
                const response = await this.kafkaClient.send(command);
                this.debug('response: ' + JSON.stringify(response))

                process.env.KAFKA = response.BootstrapBrokerStringTls
                this.app.configure(KafkaBindings.KAFKA).to({
                    ...config,
                    clientId: appMetadata.name,
                    brokers: (response.BootstrapBrokerStringTls || "").split(','),
                })
                resolve(response.BootstrapBrokerStringTls!);
                this.info('Loaded bootstrap broker')
            } catch (err) {
                this.error(err);
                reject(err);
            }
        });
    }
}
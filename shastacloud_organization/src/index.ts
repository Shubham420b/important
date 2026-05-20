/**
 * Load context
 * This must be called first before loading Application instance
 */
import {AppContext} from "./context";
AppContext.loadContext();
//Now Application instance can be loaded
import { ApplicationConfig, OrganizationApp } from './application';
import { JsonBodyParser } from "./services/bodyparserMiddleware";
import { RestBindings } from "@loopback/rest";
import { FaultHandler } from "./services";
import { PERMISSION, Util, ErrorCode, ErrorMessage, KAFKA, CONSTANT} from './global';

import { AWSBindings, KafkaAdminHandler, KafkaBindings, KafkaClientHandler, UtilBindings } from './components';
import { ShutdownOptions } from "@loopback/core";

export async function main(options: ApplicationConfig = {}) {
    global.CONSTANT = CONSTANT
    global.PERMISSION = PERMISSION
    global.ErrorCode = ErrorCode
    global.ErrorMessage = ErrorMessage
    global.KAFKA = KAFKA
    global.Util = Util
    global.faultHandler = new FaultHandler()
    const app = new OrganizationApp(options);
    await app.boot();
    
    app.bodyParser(JsonBodyParser, RestBindings.REQUEST_BODY_PARSER_JSON);

    
    let kafkaClientHandler:KafkaClientHandler | null = await app.getBinding(AWSBindings.KAFKA_HANDLER).getValue(app)
    await kafkaClientHandler.loadBootstrapBrokers()
    
    let kafkaAdminHandler: KafkaAdminHandler | null = await app.getBinding(KafkaBindings.ADMIN_HANDLER).getValue(app)
    await kafkaAdminHandler.createKafkaTopics().catch((e)=>{
        console.error('Error creating kafka topics', e)
    });
    await app.start();

    const url = app.restServer.url;
    console.log(`Server is running at ${url}`);    
   
     const cleanup = () => {
        app.unbind(AWSBindings.KAFKA_HANDLER)
        kafkaClientHandler = null;
     }

     cleanup();
    return app;
}
if (require.main === module) {
    // Run the application
    const config = {
        shutdown: {
            signals: ['SIGINT'],
            gracePeriod: 60 * 1000
          } as ShutdownOptions,
        rest: {

            basePath: '/api/v1',
            port: +(process.env.PORT ?? 3000),
            host: process.env.HOST,
            gracePeriodForClose: 5000, // 5 seconds
            openApiSpec: {
                servers: [
                    { url: `http://localhost:${process.env.PORT}/api/v1`, description: 'Local endpoint access' },
                    { url: process.env.BASE_URL, description: 'Cloud endpoint access'},
                ],
                setServersFromRequest: false,
                disabled: true,

                endpointMapping: {
                    '/openapi.json': { version: '3.0.0', format: 'json' },
                    '/openapi.yaml': { version: '3.0.0', format: 'yaml' },
                },
            },
            expressSettings: {
                'x-powered-by': false,
            }
        },
        websocket: {
            port: process.env.PORT
        },
    };
    if(process.env.NODE_ENV != 'local'){
        config.rest.openApiSpec.servers = config.rest.openApiSpec.servers.reverse();
    }
    main(config).catch(err => {
        console.error('Cannot start the application.', err);
        process.exit(1);
    });
}

/**
 * Load context
 * This must be called first before loading Application instance
 */
import {AppContext} from "./context";
AppContext.loadContext();
//Now Application instance can be loaded
import {
    ApplicationConfig,
    TelemetryApp
} from './application';


import {
    RestBindings
} from "@loopback/rest";


import {
    JsonBodyParser,
} from "./services";


import {
    FaultHandler
} from "./services/faulthandling.service";
import { CONSTANT, Util, PERMISSION, ErrorCode, ErrorMessage, KAFKA } from './global';
import { KafkaClientHandler } from './components/aws/services/kafka-client-handler.service';
import { AWSBindings } from './components/aws/keys';
import { ShutdownOptions } from '@loopback/core';
import { WebhookBindings, WebhookManager } from "./components/webhook";
export * from './application';

export async function main(options: ApplicationConfig = {}) {
    global.PERMISSION = PERMISSION
    global.CONSTANT = CONSTANT
    global.ErrorCode = ErrorCode
    global.ErrorMessage = ErrorMessage
    global.KAFKA = KAFKA
    global.Util = Util
    global.FaultHandler = new FaultHandler()

    const app = new TelemetryApp(options);
    await app.boot();
    let kafkaClientHandler:KafkaClientHandler | null = await app.getBinding(AWSBindings.KAFKA_HANDLER).getValue(app)
    await kafkaClientHandler.loadBootstrapBrokers()
    await app.start();

    const webhookManager:WebhookManager | null = await app.getBinding(WebhookBindings.WEBHOOK_MANAGER).getValue(app);
    webhookManager?.init();
    app.bodyParser(JsonBodyParser, RestBindings.REQUEST_BODY_PARSER_JSON);
    const url = app.restServer.url;
    console.log(`Server is running at ${url}`);

    const cleanup = () => {
        app.unbind(AWSBindings.KAFKA_HANDLER)
        kafkaClientHandler = null;
    }
    cleanup();
    return app
}

if (require.main === module) {
    const allowedOrigins: string[] = process.env.ALLOWED_ORIGINS
        ? process.env.ALLOWED_ORIGINS.split(',').map(o => o.trim())
        : process.env.WEB_HOST
            ? [process.env.WEB_HOST]
            : [];

    const corsOriginFn = (origin: string | undefined, cb: (err: Error | null, allow?: boolean) => void) => {
        if (!origin || origin.startsWith('http://localhost') || origin.startsWith('http://[::1]') || allowedOrigins.includes(origin)) {
            cb(null, true);
        } else {
            cb(new Error(`Origin not allowed: ${origin}`));
        }
    };

    // Run the application
    const config = {
        shutdown: {
            signals: ['SIGINT'],
            gracePeriod: 60 * 1000
          } as ShutdownOptions,
        rest: {
            cors: {
                origin: corsOriginFn,
                optionsSuccessStatus: 204,
            },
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
        
    };
    if(process.env.NODE_ENV != 'local'){
        config.rest.openApiSpec.servers = config.rest.openApiSpec.servers.reverse();
    }
    main(config).catch(err => {
        console.error('Cannot start the application.', err);
        process.exit(1);
    });
}
export * from '@loopback/rest';
export * from './application';
export * from './models';
// export * from './repositories';
/**
 * Load context
 * This must be called first before loading Application instance
 */
import {AppContext} from "./context";
AppContext.loadContext();
//Now Application instance can be loaded
import {RestBindings} from "@loopback/rest";

import {ApplicationConfig, ShastacloudInfrastructureApplication} from './application';
import {CONSTANT, ErrorCode, ErrorMessage, KAFKA, PERMISSION, Util} from './global';
import {JsonBodyParser} from "./services";
import {BulkManager} from './services/bulkManager.service';
import {FaultHandler} from './services/faulthandling.service';
import {ShutdownOptions} from '@loopback/core';
import {KafkaClientHandler, AWSBindings} from './components/aws';
import {KafkaProducerHandler, KafkaBindings} from './components/kafka';

export * from './application';
export async function main(options: ApplicationConfig = {}) {
    global.PERMISSION = PERMISSION
    global.Util = Util
    global.ErrorCode = ErrorCode
    global.ErrorMessage = ErrorMessage
    global.KAFKA = KAFKA
    global.faultHandler = new FaultHandler()
    global.CONSTANT = CONSTANT

    const app = new ShastacloudInfrastructureApplication(options);
    await app.boot();
    app.bodyParser(JsonBodyParser, RestBindings.REQUEST_BODY_PARSER_JSON);
    let kafkaClientHandler: KafkaClientHandler | null = await app.getBinding(AWSBindings.KAFKA_HANDLER).getValue(app)
    await kafkaClientHandler.loadBootstrapBrokers()
    const url = app.restServer.url;

    let kafkaproducer: KafkaProducerHandler | any = await app.getBinding(KafkaBindings.PRODUCER_HANDLER).getValue(app)

    global.bulkManager = new BulkManager(kafkaproducer)

    const payload = {"orgId":1530,"venueId":4529,"venueName":"Copy of_Abcd","venueAddress":{"addressLine":"Geneva, Switzerland","latitude":46.2043907,"longitude":6.1431577},"leafNode":true,"radiusLocation":"Geneva, Switzerland","venueType":1,"state":1,"parentPath":[],"orgTypeId":3,"duplicateOptions":{"profiles":"default","networks":"inherit","infrastructureShells":"duplicate","firmwareRelease":"venue_release","sourceSiteId":3597,"sourceVenueId":3597,"jobId":"c9891c7f-63f0-46d5-ad49-12de88fc0a51","action":"venue_duplication"},"siteId":4529,"tipVenueId":"aeef2119-3c1a-4623-92d9-e9238cde0220","venueNotes":"","country":"CH","timeZone":"Europe/Zurich"}
   // const cloudVenueProcessor = await app.getBinding('message-processor.CloudVenueProcessor').getValue(app)
   // await cloudVenueProcessor.createVenue(payload, 'unknown')
    await app.start();
    const cleanup = () => {
        app.unbind(AWSBindings.KAFKA_HANDLER)
        kafkaClientHandler = null;
    }

    cleanup();
    return app;
}

if (require.main === module) {
    const allowedOrigins: string[] = process.env.ALLOWED_ORIGINS
        ? process.env.ALLOWED_ORIGINS.split(',').map(o => o.trim())
        : process.env.WEB_HOST
            ? [process.env.WEB_HOST]
            : [];

    const corsOriginFn = (origin: string | undefined, cb: (err: Error | null, allow?: boolean) => void) => {
        if (!origin || origin.startsWith('http://localhost') || allowedOrigins.includes(origin)) {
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
            basePath: '/api',
            port: +(process.env.PORT ?? 3000),
            host: process.env.HOST,
            gracePeriodForClose: 5000, // 5 seconds
            openApiSpec: {
                servers: [
                    { url: `http://localhost:${process.env.PORT}/api`, description: 'Local endpoint access' },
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


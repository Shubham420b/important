/**
 * Load context
 * This must be called first before loading Application instance
 */
import {AppContext} from "./context";
AppContext.loadContext();
//Now Application instance can be loaded
import {RestBindings} from "@loopback/rest";
import {ApplicationConfig, ShastaNetworkApplication} from "./application";
import {AWSBindings, KafkaClientHandler} from './components';
import {CONSTANT, ErrorCode, ErrorMessage, KAFKA, PERMISSION, Util} from './global';
import {
  InfraTypeRepository,
  NetworkTypeRepository,
} from "./repositories";
import {
  JsonBodyParser,
} from "./services";
import {FaultHandler} from './services/faulthandling.service';
import {
  InfraTypeCaching,
  NetworkTypeCaching
} from "./services/typeCaching.service";
import {ShutdownOptions} from '@loopback/core';

export * from "./application";

export async function main(options: ApplicationConfig = {}) {

  global.PERMISSION = PERMISSION
  global.Util = Util
  global.ErrorCode = ErrorCode
  global.ErrorMessage = ErrorMessage
  global.KAFKA = KAFKA
  global.faultHandler = new FaultHandler()
  global.CONSTANT = CONSTANT

  const app = new ShastaNetworkApplication(options);
  await app.boot();

  app.bodyParser(JsonBodyParser, RestBindings.REQUEST_BODY_PARSER_JSON);
  let kafkaClientHandler: KafkaClientHandler | null = await app.getBinding(AWSBindings.KAFKA_HANDLER).getValue(app)
  await kafkaClientHandler.loadBootstrapBrokers()

  const url = app.restServer.url;


  global.infraTypeCache = new InfraTypeCaching(
    await app.service(InfraTypeRepository).getValue(app)
  );

  global.networkTypeCache = new NetworkTypeCaching(
    await app.service(NetworkTypeRepository).getValue(app)
  );

  await app.start();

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
      basePath: "/api/v1",
      port: +(process.env.PORT ?? 3000),
      host: process.env.HOST,
      // The `gracePeriodForClose` provides a graceful close for http/https
      // servers with keep-alive clients. The default value is `Infinity`
      // (don't force-close). If you want to immediately destroy all sockets
      // upon stop, set its value to `0`.
      // See https://www.npmjs.com/package/stoppable
      gracePeriodForClose: 5000, // 5 seconds
      openApiSpec: {
        servers: [
          {url: `http://localhost:${process.env.PORT}/api/v1`, description: 'Local endpoint access'},
          {url: process.env.BASE_URL, description: 'Cloud endpoint access'},
        ],
        setServersFromRequest: false,
        disabled: true,
        endpointMapping: {
          "/openapi.json": {version: "3.0.0", format: "json"},
          "/openapi.yaml": {version: "3.0.0", format: "yaml"},
        },
      },
      expressSettings: {
        'x-powered-by': false,
      }
    },

  };
  if (process.env.NODE_ENV != 'local') {
    config.rest.openApiSpec.servers = config.rest.openApiSpec.servers.reverse();
  }
  main(config).catch((err) => {
    console.error("Cannot start the application.", err);
    process.exit(1);
  });
}

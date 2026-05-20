import {AppContext} from "./context";
AppContext.loadContext()

import {RestBindings} from "@loopback/rest";
import {ApplicationConfig, ShastaDigitalBusinessApplication} from './application';
import {CONSTANT, ErrorCode, ErrorMessage, KAFKA, Util, PERMISSION} from './global';
import {JsonBodyParser} from "./services/bodyparserMiddleware";
import {FaultHandler} from './services/faulthandling.service';
import {ShutdownOptions} from '@loopback/core';
import {KafkaClientHandler, AWSBindings} from './components/aws';


export async function main(options: ApplicationConfig = {}) {
  global.PERMISSION = PERMISSION
  global.ErrorCode = ErrorCode
  global.ErrorMessage = ErrorMessage
  global.CONSTANT = CONSTANT
  global.KAFKA = KAFKA
  global.Util = Util
  global.faultHandler = new FaultHandler()

  const app = new ShastaDigitalBusinessApplication(options);
  await app.boot();
  app.bodyParser(JsonBodyParser, RestBindings.REQUEST_BODY_PARSER_JSON);
  app.bind(RestBindings.REQUEST_BODY_PARSER_OPTIONS).to({
    json: {limit: '2MB'},
    text: {limit: '1MB'},
  });

  let kafkaClientHandler: KafkaClientHandler | null = await app.getBinding(AWSBindings.KAFKA_HANDLER).getValue(app)
  await kafkaClientHandler.loadBootstrapBrokers()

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
          {url: `http://localhost:${process.env.PORT}/api/v1`, description: 'Local endpoint access'},
          {url: process.env.BASE_URL, description: 'Cloud endpoint access'},
        ],
        setServersFromRequest: false,
        disabled: true,
        endpointMapping: {
          '/openapi.json': {version: '3.0.0', format: 'json'},
          '/openapi.yaml': {version: '3.0.0', format: 'yaml'},
        },
        expressSettings: {
          'x-powered-by': false,
        }
      },
    },
  };
  if (process.env.NODE_ENV != 'local') {
    config.rest.openApiSpec.servers = config.rest.openApiSpec.servers.reverse();
  }
  main(config).catch(err => {
    console.error('Cannot start the application.', err);
    process.exit(1);
  });
}


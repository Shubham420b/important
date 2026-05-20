import {
  AuthenticationComponent,
  registerAuthenticationStrategy
} from '@loopback/authentication';

import {
  BootMixin
} from '@loopback/boot';

import {
  ApplicationConfig,
  createBindingFromClass
} from '@loopback/core';

import {
  RepositoryMixin
} from '@loopback/repository';

import {
  RestApplication
} from '@loopback/rest';

import {
  RestExplorerBindings,
  RestExplorerComponent
} from '@loopback/rest-explorer';


import {
  ServiceMixin
} from '@loopback/service-proxy';

import path from 'path';
import {
  JWTAuthenticationStrategy,
  CustomAuthenticationStrategy,
} from './authentication';


import {
  MySequence
} from './sequence';

import {
  SecuritySpecEnhancer,
  OrgUtility,
  TelDataService,
  SwitchConfigService,
  APConfigService,
  StatisticsService,
  APCommandsService,
  NetworkUtilService
} from './services';



import {
  swaggerMiddle
} from './middleware/swaggerMiddleware';


import { APIClientComponent, AWSComponent, CGWComponent, KafkaComponent, MessageProcessorBooter, RedisComponent, SessionComponent, MPSKComponent } from './components';
import { EntityComponent } from './components/entity';
import { MetricsCollectorBooter, MetricsComponent } from './components/metrics';
import { CronComponent } from '@loopback/cron';
import { UtilComponent } from './components/util';
import { CacheComponent } from './components/cache';
import { UploadService } from './services/upload.service';
export { ApplicationConfig };

export class AccessApp extends BootMixin(
  ServiceMixin(RepositoryMixin(RestApplication)),
) {
  constructor(options: ApplicationConfig = {}) {
    super(options);
    
    this.component(APIClientComponent)
    this.component(CGWComponent);
    this.component(KafkaComponent);
    this.component(RedisComponent);
    this.component(AWSComponent);
    this.component(SessionComponent);
    this.component(AuthenticationComponent);
    this.component(MetricsComponent);
    this.component(CacheComponent);
    this.component(CronComponent);
    this.component(UtilComponent)
    this.component(MPSKComponent);
    this.component(EntityComponent);
    this.service(OrgUtility, 'org-service');
    this.bind('services.UploadService').toClass(UploadService);

    this.service(TelDataService, 'teldata-service');
    this.service(SwitchConfigService, 'switchconfig-service');
    this.service(APConfigService, 'apconfig-service');
    this.service(StatisticsService, 'statistics-service');
    this.service(APCommandsService, 'ap-commands-service');
    this.service(NetworkUtilService, 'network-util-service');

    this.booters(MessageProcessorBooter);
    this.booters(MetricsCollectorBooter);
    this.add(createBindingFromClass(SecuritySpecEnhancer));

    // this.booters(WebsocketControllerBooter);
    // Register the Auth0 JWT authentication strategy
    registerAuthenticationStrategy(this, JWTAuthenticationStrategy);
    registerAuthenticationStrategy(this, CustomAuthenticationStrategy)

    // Set up the custom sequence
    this.sequence(MySequence);

    // Set up default home page
    this.static('/', path.join(__dirname, '../public'));

    // Customize @loopback/rest-explorer configuration here
    this.configure(RestExplorerBindings.COMPONENT).to({
      path: '/explorer',
      indexTitle: 'Access'
    });

    this.component(RestExplorerComponent);
    this.middleware(swaggerMiddle)

    this.projectRoot = __dirname;
    // Customize @loopback/boot Booter Conventions here
    this.bootOptions = {
      controllers: {
        // Customize ControllerBooter Conventions here
        dirs: ['controllers'],
        extensions: ['.controller.js'],
        nested: true,
      },
    };


  }
}


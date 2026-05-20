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
  VenueBusinessGrid,
  VenueMSPGrid,
  VenueShastaGrid,
  PdfReportService
} from './services';



import {
  swaggerMiddle
} from './middleware/swaggerMiddleware';


import { GraphService } from './services/graph.service';
import { InfraFlatGrid, InfraTreeGrid,InfraFieldSelector, VenueFieldSelector, VenueFlatGrid, InfraAssociationGrid, VenueFunctions } from './services/datagrid';
import { OrgFieldSelector } from './services/datagrid/org/org-field-selector';
import { OrgFlatGrid } from './services/datagrid/org/org-flat';
import { OrgFilterGrid } from './services/datagrid/org/org-filter';
import { ClientGraphQueryBuilder, InfraGraphQueryBuilder, OrgGraphQueryBuilder, VenueGraphQueryBuilder } from './services/datagrid/graph-queries';
import { APIClientComponent, AWSComponent, CGWComponent, EntityComponent, KafkaComponent, MessageProcessorBooter, MetricsCollectorBooter, MetricsComponent, RedisComponent, SessionComponent, TipComponent, WebhookComponent } from './components';
import { OrgAlarmDashboard, OrgMain, OrgUtilGrid } from './services/datagrid/org';
import { CacheComponent } from './components/cache';
import { CronComponent } from '@loopback/cron';
import { CacheCronJob } from './job';
import { UtilComponent } from './components/util';
import { ClientFieldSelector } from './services/datagrid/client/client-field-selector';
import { InfraClientFlatGrid } from './services/datagrid/client/infra-client-flat';
import { OrgClientFlatGrid, VenueClientFlatGrid } from './services/datagrid/client';
export { ApplicationConfig };

export class TelemetryApp extends BootMixin(
  ServiceMixin(RepositoryMixin(RestApplication)),
) {
  constructor(options: ApplicationConfig = {}) {
    super(options);
    
    this.component(APIClientComponent)
    this.component(TipComponent)
    this.component(KafkaComponent);
    this.component(RedisComponent);
    this.component(AWSComponent);
    this.component(SessionComponent);
    this.component(AuthenticationComponent);
    this.component(MetricsComponent);
    this.component(CacheComponent);
    this.component(CronComponent);
    this.component(UtilComponent)
    this.component(WebhookComponent)
    this.component(CGWComponent);
    this.component(EntityComponent);
    this.service(OrgUtility, 'org-service');
    this.service(GraphService, 'graph-service');
    this.service(VenueBusinessGrid, 'venue-business-grid');
    this.service(VenueMSPGrid, 'venue-msp-grid');
    this.service(VenueShastaGrid, 'venue-shasta-grid');
    this.service(InfraTreeGrid, 'infra-tree-grid');
    this.service(InfraFlatGrid, 'infra-flat-grid');
    this.service(VenueFlatGrid, 'venue-flat-grid');
    this.service(InfraFieldSelector, 'infra-field-selector');
    this.service(VenueFieldSelector, 'venue-field-selector');
    this.service(VenueFunctions, 'venue-functions');
    this.service(InfraAssociationGrid,'infra-association-grid');
    this.service(OrgAlarmDashboard, 'org-alarm-dashboard-grid')
    this.service(OrgFieldSelector,'org-field-selector');
    this.service(OrgFilterGrid,'org-filter-grid');
    this.service(OrgFlatGrid,'org-flat-grid');
    this.service(OrgMain, 'org-main-grid')
    this.service(OrgUtilGrid, 'org-util-grid')
    this.service(OrgGraphQueryBuilder, 'org-graph-query-builder');
    this.service(VenueGraphQueryBuilder, 'venue-graph-query-builder');
    this.service(InfraGraphQueryBuilder, 'infra-graph-query-builder');
    this.service(ClientGraphQueryBuilder, 'client-graph-query-builder');
    this.service(ClientFieldSelector, 'client-field-selector');
    this.service(InfraClientFlatGrid, 'infra-client-flat-grid');
    this.service(VenueClientFlatGrid, 'venue-client-flat-grid');
    this.service(OrgClientFlatGrid, 'org-client-flat-grid');
    this.service(PdfReportService, 'pdf-report-service');


    this.booters(MessageProcessorBooter);
    this.booters(MetricsCollectorBooter);
    this.add(createBindingFromClass(SecuritySpecEnhancer));
    this.add(createBindingFromClass(CacheCronJob));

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
      indexTitle: 'Telemetry'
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


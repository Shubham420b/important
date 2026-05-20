import {
  AuthenticationComponent, registerAuthenticationStrategy
} from '@loopback/authentication';
import {BootMixin} from '@loopback/boot';
import {ApplicationConfig, createBindingFromClass} from '@loopback/core';
import {RepositoryMixin} from '@loopback/repository';
import {
  RestExplorerBindings,
  RestExplorerComponent
} from '@loopback/rest-explorer';

import {ServiceMixin} from '@loopback/service-proxy';
import {CustomAuthenticationStrategy, JWTAuthenticationStrategy} from './authentication';
import {MySequence} from './sequence';
import {OrgUtility, SecuritySpecEnhancer} from './services';
export {ApplicationConfig};
import { WebsocketApplication } from "./websockets/websocket.application";
import { WebsocketControllerBooter } from "./websockets/websocket.booter";
import { swaggerMiddle } from './middleware/swaggerMiddleware';
import path from 'path';
import { BulkManager } from './services/bulkManager.service';
import { ProviderBooter } from './booters';
import {MessageProcessorBooter, KafkaComponent, AWSComponent, SessionComponent, Auth0Component, APIClientComponent, TipComponent, RedisComponent, EmailComponent, CGWComponent, EntityComponent, FirebaseComponent, UtilComponent, VenueComponent, CacheComponent } from './components';
import { ApiKeyFieldSelector, ApiKeyFlatGrid } from './services/datagrid/apikey';

/**
 * Main application class for the Organization Service.
 * This class extends BootMixin, ServiceMixin, and RepositoryMixin to provide
 * a complete application setup with booting, service injection, and repository capabilities.
 * 
 * The application includes various components for:
 * - Authentication and authorization
 * - WebSocket support
 * - Message processing (Kafka)
 * - AWS services integration
 * - Auth0 authentication
 * - Firebase integration
 * - Email services
 * - Redis caching
 * - API client functionality
 * - Session management
 * - Entity management
 * - And more...
 * 
 * @class OrganizationApp
 * @extends {BootMixin(ServiceMixin(RepositoryMixin(WebsocketApplication)))}
 */
export class OrganizationApp extends BootMixin(
  ServiceMixin(RepositoryMixin(WebsocketApplication)),
) {
  /**
   * Creates an instance of OrganizationApp.
   * Initializes all necessary components, services, and configurations for the application.
   * 
   * @param {ApplicationConfig} options - Application configuration options
   */
  constructor(options: ApplicationConfig = {}) {
    super(options);

    this.component(UtilComponent);
    this.component(APIClientComponent);
    this.component(RedisComponent);
    this.component(TipComponent);
    this.component(SessionComponent);
    this.component(AuthenticationComponent);
    this.component(KafkaComponent);
    this.component(AWSComponent);
    this.component(Auth0Component);
    this.component(FirebaseComponent)
    this.component(EmailComponent);
    this.component(CGWComponent)
    this.component(EntityComponent);
    this.component(VenueComponent);
    this.component(CacheComponent);

    this.service(OrgUtility, 'org-utility');
    this.service(BulkManager, 'bulk-manager');
    this.service(ApiKeyFlatGrid, 'api-key-flat-grid');
    this.service(ApiKeyFieldSelector, 'api-key-field-selector');
    this.add(createBindingFromClass(SecuritySpecEnhancer));
    
    this.booters(MessageProcessorBooter);
    this.booters(ProviderBooter)
    this.booters(WebsocketControllerBooter);

    registerAuthenticationStrategy(this, JWTAuthenticationStrategy);
    registerAuthenticationStrategy(this, CustomAuthenticationStrategy)


    this.sequence(MySequence);

    // Customize @loopback/rest-explorer configuration here
    this.configure(RestExplorerBindings.COMPONENT).to({
      path: '/explorer',
      indexTitle: "Organization Service"
    });
    this.component(RestExplorerComponent);
    this.middleware(swaggerMiddle);
    this.static('/', path.join(__dirname, '../public'));

    this.projectRoot = __dirname;
    // Customize @loopback/boot Booter Conventions here
    this.bootOptions = {
      controllers: {
        // Customize ControllerBooter Conventions here
        dirs: ['controllers'],
        extensions: ['.controller.js'],
        nested: true,
      },
      websocketControllers: {
        dirs: ['controllers'],
        extensions: ['.controller.ws.js'],
        nested: true,
      }
    };

  }
}


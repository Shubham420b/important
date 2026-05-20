import {AuthenticationComponent, registerAuthenticationStrategy} from '@loopback/authentication';
import {BootMixin} from '@loopback/boot';
import {ApplicationConfig, createBindingFromClass} from '@loopback/core';
import {RepositoryMixin} from '@loopback/repository';
import {RestApplication} from '@loopback/rest';
import {
  RestExplorerBindings,
  RestExplorerComponent
} from '@loopback/rest-explorer';
import {ServiceMixin} from '@loopback/service-proxy';
import path from 'path';
import {CustomAuthenticationStrategy, JWTAuthenticationStrategy} from './authentication';
import {swaggerMiddle} from './middleware';
import {MySequence} from './sequence';
import {AttachmentService, HierarchySession, OrgUtility, SecuritySpecEnhancer, TicketApiService} from './services';
import {APIClientComponent} from './components/api-client';
import {AWSComponent} from './components/aws';
import {KafkaComponent, MessageProcessorBooter} from './components/kafka';
import {SessionComponent} from './components/session';
import {TipComponent} from './components/tip';
import {CGWComponent} from './components/cgw';
import {EntityComponent} from './components/entity';
import {CacheComponent} from './components/cache';
import {MSPFQDNComponent} from './components/msp-fqdn';
import {UtilComponent} from './components/util';

export {ApplicationConfig};

export class ShastaDigitalBusinessApplication extends BootMixin(
  ServiceMixin(RepositoryMixin(RestApplication)),
) {
  constructor(options: ApplicationConfig = {}) {
    super(options);

    this.component(APIClientComponent);
    this.component(TipComponent);
    this.component(KafkaComponent);
    this.component(AWSComponent);
    this.component(SessionComponent);
    this.component(AuthenticationComponent);
    this.component(CGWComponent);
    this.component(EntityComponent);
    this.component(MSPFQDNComponent);
    this.component(CacheComponent);
    this.component(UtilComponent);

    this.service(OrgUtility, 'org-service');
    this.service(TicketApiService, 'ticketapi');
    this.service(AttachmentService, 'attachment')
    this.add(createBindingFromClass(SecuritySpecEnhancer));
    this.service(HierarchySession, 'hierarchy')

    this.booters(MessageProcessorBooter);

    registerAuthenticationStrategy(this, JWTAuthenticationStrategy);
    registerAuthenticationStrategy(this, CustomAuthenticationStrategy)

    // Set up the custom sequence
    this.sequence(MySequence);

    // Set up default home page
    this.static('/', path.join(__dirname, '../public'));

    // Customize @loopback/rest-explorer configuration here
    this.configure(RestExplorerBindings.COMPONENT).to({
      path: '/explorer',
      indexTitle: "Support Service"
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

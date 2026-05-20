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
import {APIClientComponent, AWSComponent, CGWComponent, EntityComponent, KafkaComponent, MessageProcessorBooter, SessionComponent, TipComponent} from './components';
import {swaggerMiddle} from './middleware/swaggerMiddleware';
import {MySequence} from './sequence';
import {APConfigService, BackProcessingService, CloudEventService, ConfigAuditService, HierarchySession, InfraFunctionService, InfraProcessingService, NetworkService, OrgTypeSession, OrgUtility, ProfileService, SecuritySpecEnhancer, SmartRetryService, SwitchConfigService} from './services';
import {NetworkFieldSelector} from './services/datagrid/network/network-field-selector';
import {NetworkFlatGrid} from './services/datagrid/network/network-flat';
import {ProfileFlatGrid} from './services/datagrid/profile/profile-flat';
import {ProfileFieldSelector} from './services/datagrid/profile/profile-field-selector';
import {UtilComponent} from './components/util';

export {ApplicationConfig};

export class ShastaNetworkApplication extends BootMixin(
  ServiceMixin(RepositoryMixin(RestApplication)),
) {
  constructor(options: ApplicationConfig = {}) {
    super(options);

    this.component(APIClientComponent)
    this.component(AuthenticationComponent);
    this.component(KafkaComponent);
    this.component(AWSComponent);
    this.component(TipComponent);
    this.component(SessionComponent);
    this.component(CGWComponent);
    this.component(EntityComponent);
    this.component(UtilComponent);

    this.service(OrgUtility, 'org-service');
    this.service(NetworkService, 'network-service');
    this.service(ProfileService, 'profile-service');
    this.service(InfraFunctionService, 'function-service');
    this.service(SmartRetryService, 'smartretry-service');
    this.service(ConfigAuditService, 'configaudit-service');
    this.service(SwitchConfigService, 'switchconfig-service');
    this.service(APConfigService, 'apconfig-service');
    this.service(CloudEventService, 'cloudevent-service');
    this.service(BackProcessingService, 'backprocessing-service');
    this.service(InfraProcessingService, 'infraprocessing-service');
    this.service(HierarchySession, 'hierarchy');
    this.service(OrgTypeSession, 'org-type-session');
    this.service(NetworkFlatGrid, 'network-flat-grid');
    this.service(NetworkFieldSelector, 'network-field-selector');
    this.service(ProfileFlatGrid, 'profile-flat-grid');
    this.service(ProfileFieldSelector, 'profile-field-selector');

    this.booters(MessageProcessorBooter)

    this.add(createBindingFromClass(SecuritySpecEnhancer));


    registerAuthenticationStrategy(this, JWTAuthenticationStrategy);
    registerAuthenticationStrategy(this, CustomAuthenticationStrategy)

    // Set up the custom sequence
    this.sequence(MySequence);

    // Set up default home page
    this.static('/', path.join(__dirname, '../public'));

    // Customize @loopback/rest-explorer configuration here
    this.configure(RestExplorerBindings.COMPONENT).to({
      path: '/explorer',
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

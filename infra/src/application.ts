import {AuthenticationComponent, registerAuthenticationStrategy} from '@loopback/authentication';
import {BootMixin} from '@loopback/boot';
import {ApplicationConfig, createBindingFromClass} from '@loopback/core';
import {RepositoryMixin} from '@loopback/repository';
import {RestApplication, RestBindings} from '@loopback/rest';
import {
    RestExplorerBindings,
    RestExplorerComponent
} from '@loopback/rest-explorer';
import {ServiceMixin} from '@loopback/service-proxy';
import path from 'path';
import {CustomAuthenticationStrategy, JWTAuthenticationStrategy} from './authentication';
import {swaggerMiddle} from './middleware/swaggerMiddleware';
import {MySequence} from './sequence';
import {CommandHistoryService, InfraFunctions, OrgUtility, SecuritySpecEnhancer} from './services';
import {NetworkFlatGrid} from './services/datagrid/network/network-flat';
import {NetworkFieldSelector} from './services/datagrid/network/network-field-selector';
import {ProfileFlatGrid} from './services/datagrid/profile/profile-flat';
import {ProfileFieldSelector} from './services/datagrid/profile/profile-field-selector';
import {vStackComponent, UtilComponent, APIClientComponent, AWSComponent, CacheComponent, CGWComponent, CommandHistoryComponent, EntityComponent, KafkaComponent, MessageProcessorBooter, MSPFQDNComponent, PkiComponent, SessionComponent, TipComponent} from './components';
import {MPSKComponent} from './components/mpsk';

export {ApplicationConfig};

export class ShastacloudInfrastructureApplication extends BootMixin(
    ServiceMixin(RepositoryMixin(RestApplication)),
) {
    constructor(options: ApplicationConfig = {}) {
        super(options);
        this.bind(RestBindings.REQUEST_BODY_PARSER_OPTIONS).to({
            limit: '10MB', // Increases limit to 10MB globally
        });

        this.component(APIClientComponent)
        this.component(AuthenticationComponent);
        this.component(CGWComponent);
        this.component(KafkaComponent);
        this.component(AWSComponent);
        this.component(TipComponent);
        this.component(SessionComponent);
        this.component(EntityComponent);
        this.component(UtilComponent);
        this.component(MSPFQDNComponent);
        this.component(CacheComponent);
        this.component(PkiComponent);
        this.component(CommandHistoryComponent);
        this.component(vStackComponent);
        this.component(MPSKComponent);

        this.service(OrgUtility, 'org-service');
        this.service(InfraFunctions, 'infra-service');
        this.service(CommandHistoryService, 'command-history');
        this.service(NetworkFlatGrid, 'network-flat-grid');
        this.service(NetworkFieldSelector, 'network-field-selector');
        this.service(ProfileFlatGrid, 'profile-flat-grid');
        this.service(ProfileFieldSelector, 'profile-field-selector');
        this.add(createBindingFromClass(SecuritySpecEnhancer));
        this.booters(MessageProcessorBooter)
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

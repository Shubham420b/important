import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { UtilBindings } from "./keys";
import { APConfigUtil, RetryUtil, SDKMigrationUtil,CSDKMigrationUtil, TokenHandler ,CloudEventUtil, SmartRetryUtil, ConfigAuditUtil, DeviceConnectionObserverUtil, ModelMismatchUtil, ProfileUtil, NetworkUtil, SwitchConfigUtil, InfraProcessUtil, BackProcessUtil} from "./sevices";
import {CommonUtilSDK} from './sevices/comman-util-sdk';
import {ConfigUtil} from './sevices/config-util.service';


@injectable({tags: {[ContextTags.KEY]: UtilBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class UtilComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        RetryUtil,
        TokenHandler,
        SDKMigrationUtil,
        CSDKMigrationUtil,
        CommonUtilSDK,
        CloudEventUtil,
        SmartRetryUtil,
        ConfigAuditUtil,
        ConfigUtil,
        ProfileUtil,
        NetworkUtil,
        APConfigUtil,
        SwitchConfigUtil,
        InfraProcessUtil,
        BackProcessUtil,
        ModelMismatchUtil,
        DeviceConnectionObserverUtil
    ];

}

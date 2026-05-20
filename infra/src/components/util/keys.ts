import { BindingKey } from "@loopback/core";
import { UtilComponent } from "./util.component";
import { APConfigUtil, BackProcessUtil, CloudEventUtil, CSDKMigrationUtil, DeviceConnectionObserverUtil, InfraProcessUtil, ModelMismatchUtil, NetworkUtil, ProfileUtil, RetryUtil, SDKMigrationUtil, SmartRetryUtil, SwitchConfigUtil, TokenHandler } from "./sevices";
import {CommonUtilSDK} from './sevices/comman-util-sdk';
import {ConfigAuditUtil} from './sevices/configaudit-util.service';
import {ConfigUtil} from './sevices/config-util.service';

/**
 * This namespace contains constants representing binding keys for various utility-related components.
 *
 * @remarks
 * These binding keys can be used to inject instances of utility components and services into other parts of the application.
 * Each constant corresponds to a specific utility component or service, allowing for easy integration and dependency injection.
 */
export namespace UtilBindings {
    /**
     * The binding key for the Utility Component.
     *
     * The Utility Component is a context-scoped component that provides a set of utility services and functions.
     * It is used to provide a set of utility services and functions to other parts of the application.
     */
    export const COMPONENT = BindingKey.create<UtilComponent>('components.UtilComponent');

    export const RETRY_UTIL = BindingKey.create<RetryUtil>('util.RetryUtil');
    export const TOKEN_HANDLER = BindingKey.create<TokenHandler>('util.TokenHandler');
    export const SDK_MIGRATION_UTIL = BindingKey.create<SDKMigrationUtil>('util.SDKMigrationUtil');
    export const CSDK_MIGRATION_UTIL = BindingKey.create<CSDKMigrationUtil>('util.CSDKMigrationUtil');
    export const COMMON_UTIL_SDK = BindingKey.create<CommonUtilSDK>('util.CommonUtilSDK');

    export const CLOUD_EVENT_UTIL = BindingKey.create<CloudEventUtil>('util.CloudEventUtil');
    export const SMARTRETRY_UTIL = BindingKey.create<SmartRetryUtil>('util.SmartRetryUtil');
    export const CONFIGAUDIT_UTIL = BindingKey.create<ConfigAuditUtil>('util.ConfigAuditUtil');
    export const CONFIG_UTIL = BindingKey.create<ConfigUtil>('util.ConfigUtil');
    export const PROFILE_UTIL = BindingKey.create<ProfileUtil>('util.ProfileUtil');
    export const NETWORK_UTIL = BindingKey.create<NetworkUtil>('util.NetworkUtil');
    export const APCONFIG_UTIL = BindingKey.create<APConfigUtil>('util.APConfigUtil');
    export const SWITCHCONFIG_UTIL = BindingKey.create<SwitchConfigUtil>('util.SwitchConfigUtil');
    export const INFRA_PROCESS_UTIL = BindingKey.create<InfraProcessUtil>('util.InfraProcessUtil');
    export const BACKPROCESS_UTIL = BindingKey.create<BackProcessUtil>('util.BackProcessUtil');
    export const MODEL_MISMATCH_UTIL = BindingKey.create<ModelMismatchUtil>('util.ModelMismatchUtil');
    export const DEVICE_CONNECTION_OBSERVER = BindingKey.create<DeviceConnectionObserverUtil>('util.DeviceConnectionObserverUtil');
  export const MULTI_PASSPHRASE_SERVICE = 'services.MultiPassphraseService';
  }

import { BindingKey } from "@loopback/core";
import { UtilComponent } from "./util.component";
import { RetryUtil } from "./sevices";
import { TokenHandler } from "./sevices/token-handler.service";
// import { SwitchConfigUtil } from "./sevices";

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
    // export const SWITCHCONFIG_UTIL = BindingKey.create<SwitchConfigUtil>('util.SwitchConfigUtil');

  }

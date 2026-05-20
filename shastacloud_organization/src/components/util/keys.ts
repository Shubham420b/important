import { BindingKey } from "@loopback/core";
import { UtilComponent } from "./util.component";
import { CipherHandler, IdentityAccessUtil,GoogleAPIHandler,RetryUtil } from "./sevices";
import { CipherConfig } from "./types";
import { TokenHandler } from "./sevices/token-handler.service";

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

    /**
     * The binding key for the Cipher Handler service.
     *
     * The Cipher Handler service provides functionality for encrypting and decrypting strings.
     * It is used to secure sensitive information.
     */
    export const CIPHER_HANDLER = BindingKey.create<CipherHandler>('util.CipherHandler');

    /**
     * The binding key for the Cipher configuration.
     *
     * The Cipher configuration is used to configure the Cipher Handler service.
     * It contains the key and initialization vector used for encryption and decryption.
     */
    export const CIPHER_CONFIG = BindingKey.create<CipherConfig>('util.CipherConfig');

    /**
     * The binding key for the Identity Access Utility service.
     *
     * The Identity Access Utility service provides functionality for managing identity and access.
     * It is used to manage identity and access to the application.
     */
    export const IDENTITY_ACCESS_UTIL = BindingKey.create<IdentityAccessUtil>('util.IdentityAccessUtil');

    
    /**
     * The binding key for the Google API Handler service.
     *
     * The Google API Handler service provides functionality for interacting with the Google API.
     * It is used to make requests to the Google API and handle the responses.
     *
     * @remarks
     * The Google API Handler service is a singleton-scoped service. This means that it is instantiated once and shared across the application.
     * You can use the `GOOGLE_API_HANDLER` binding key to inject an instance of the Google API Handler service into other services or controllers.
     */
    export const GOOGLE_API_HANDLER = BindingKey.create<GoogleAPIHandler>('util.GoogleAPIHandler');
    export const RETRY_UTIL = BindingKey.create<RetryUtil>('util.RetryUtil');
    export const TOKEN_HANDLER = BindingKey.create<TokenHandler>('util.TokenHandler');
}

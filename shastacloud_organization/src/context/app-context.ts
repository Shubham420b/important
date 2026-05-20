import * as dotenv from "dotenv";
dotenv.config();

import path from "path";
import fs from "fs";
import { ENV, ENV_VALUES, ENV_INFO } from "./values";

/**
 * A class to manage the application context, including environment variables and their validation.
 */
export class AppContext {

    /**
     * Loads the application context by setting up environment variables and validating their values.
     *
     * @remarks
     * This function performs the following tasks:
     * 1. Checks if the 'NODE_ENV' environment variable is defined. If not, it logs an error message and exits the application.
     * 2. Constructs the path to the .env file based on the 'NODE_ENV' value and loads it using dotenv.
     * 3. Iterates through the predefined environment variables and performs validation checks.
     * 4. If a variable is missing or has an invalid value, it logs an error message, debug information, and sets a flag to exit the application.
     * 5. If a variable has a default value, it logs a warning message, sets the default value, and logs debug information.
     * 6. If the exit flag is set, it logs an error message and exits the application.
     * 7. If there are any default values to be set, it assigns them to the process.env object.
     *
     * @returns {void}
     */
    static loadContext(): void {
        if (!process.env.NODE_ENV) {
            console.error(`No 'NODE_ENV' environment variable defined, hence exiting the app`)
            process.exit(1);
        }
        const endpoint = process.env.NODE_ENV + '.env'
        let dotenvPath = path.resolve(process.cwd(), endpoint)
        if (fs.existsSync(dotenvPath)) {
            console.log('Loading environment ' + endpoint);
            dotenv.config({ path: endpoint, override: true });
        }
        const _env = process.env;
        let exitTheApp: boolean = false;
        const defaultEnvs: { [attribute: ENV]: string } = {}

        const maxAuth0TenantKeys = Object.keys(ENV_VALUES).filter(key => key.startsWith('AUTH0_TENANT_')).length;
        let auth0TenantKeysCounter = 0;
        for (const key in ENV_VALUES) {
           
            const detail: ENV_INFO = ENV_VALUES[key];
            if(key.startsWith('AUTH0_TENANT_')){
                const keyArr: string[] = [];
                if(detail.hasOwnProperty('fieldRegex')){
                    for(let [field, value] of Object.entries(_env)){
                        if(detail.fieldRegex!.test(field)){
                            if (detail.hasOwnProperty('regex') && !detail.regex?.test(value!)) {
                                // Failed
                                console.error(`Invalid value received for '${key}': ${value}`)
                                console.debug(`${key}: ${detail.description}`)
                            }else{
                                keyArr.push(field)
                                auth0TenantKeysCounter++;
                            }
                        }
                    }
                    if(keyArr.length){
                        console.log(key,'('+keyArr.length+'):',keyArr,'\n')
                    }
                }else{
                    console.error(`No fieldRegex found for '${key}'`)
                    console.debug(`${key}: ${detail.description}`)
                }
                if(!keyArr.length){
                    console.error(`No value received for '${key}'`)
                    console.debug(`${key}: ${detail.description}`)
                    exitTheApp = true;
                }
                continue; 
            }
            const _value = _env[key];
            if (_value) {
                if (detail.hasOwnProperty('regex') && !detail.regex?.test(_value)) {
                    // Failed
                    console.error(`Invalid value received for '${key}': ${_value}`)
                    console.debug(`${key}: ${detail.description}`)
                    exitTheApp = true;
                }
                if (detail.hasOwnProperty('mandatory') && detail.test && !detail.test(detail.mandatory![_value], _env)) {
                    // Failed
                    console.error(`Missing mandatory values for ${key}: ${_value}`)
                    console.debug(`${key}: ${detail.description}`)
                    exitTheApp = true;
                }
            } else {
                if (detail.hasOwnProperty('defaultValue') && detail?.defaultValue) {
                    console.warn(`No value received for '${key}'`)
                    console.info(`Setting default value for '${key}': ${detail.defaultValue}`);
                    console.debug(`${key}: ${detail.description}`)
                    defaultEnvs[key] = detail.defaultValue!;

                } else if (detail.hasOwnProperty('optional') && detail.test) {
                    if (!detail.test(detail.optional!, _env)) {
                        // Failed
                        console.error(`Missing optional values for ${key}: ${detail.optional}`)
                        console.debug(`${key}: ${detail.description}`)
                        exitTheApp = true;
                    }else{
                        console.info(`Optional key present for '${key}': ${detail.optional}`);
                    }
                } else {
                    // Failed
                    console.error(`No value received for '${key}'`)
                    console.debug(`${key}: ${detail.description}`)
                    exitTheApp = true;
                }
            }
        }
        if(maxAuth0TenantKeys && auth0TenantKeysCounter && !(auth0TenantKeysCounter % maxAuth0TenantKeys == 0)){
            console.error(`Missing some auth0 tenant keys value`)
            exitTheApp = true;
        }
        if (exitTheApp) {
            console.error(`Required environment variable not defined, hence exiting the app`)
            process.exit(1);
        }
        if (Object.keys(defaultEnvs).length > 0) {
            Object.assign(process.env, defaultEnvs)
        }
    }
}

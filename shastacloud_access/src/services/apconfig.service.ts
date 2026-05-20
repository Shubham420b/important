import { BindingScope, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../logging/base-logger";
import { Request, RestBindings } from "@loopback/rest";
import _ from "lodash";

@injectable({ scope: BindingScope.TRANSIENT })
export class APConfigService extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST, { optional: true })
        protected req: Request
    ) {
        super({
            method: req?.method || "APConfigService",
            identifier: `user:${(req?.headers?.user as any)?.sub || "APConfigService"}`,
            url: req?.url || "URL//",
            os: Util.currentOS(req?.headers),
            browser: Util.currentBrowser(req?.headers)
        });
    }

      async mergeAPProfile(inheritConfig: any, profileConfig: any, suffix: string = 'ProfileValue',  logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`mergeAPProfile -- inheritConfig : ${JSON.stringify(inheritConfig)} profileConfig: ${JSON.stringify(profileConfig)}`);

            var mergedConfig: any = _.cloneDeep(inheritConfig);
            let inheritPorts = {} as any;
            let finalPorts = [] as any;

            mergedConfig.ledsProfileValue = profileConfig.leds

            if (inheritConfig?.Ports && inheritConfig.Ports.length > 0) {
                inheritConfig.Ports.map((prt: any) => {
                    inheritPorts[prt.name] = {} as any;
                    for (let key in prt) {
                        inheritPorts[prt.name][key] = prt[key];
                    }
                })

                this.debugWithPrefix(logPrefix,`mergeAPProfile -- inheritPorts : ${JSON.stringify(inheritPorts)}}`);

                profileConfig.Ports.map((prt: any) => {
                    if(!inheritPorts[prt.name]){
                        inheritPorts[prt.name] = {} as any;
                    }
                    let localPortObj = _.cloneDeep(prt);

                    for (let key in localPortObj) {
                        if (key !== 'name' && key !== 'ieee8021x')
                            inheritPorts[prt.name][`${key}${suffix}`] = localPortObj[key];
                    }
                    finalPorts.push(inheritPorts[prt.name]);
                })

                mergedConfig.Ports = finalPorts;
            }
            this.infoWithPrefix(logPrefix,`mergeAPProfile -- Configuration : ${JSON.stringify(mergedConfig)}`);

            return mergedConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`mergeAPProfile:  Error while merging the inherit configuration : `,err);
            throw err;
        }

    }
}
